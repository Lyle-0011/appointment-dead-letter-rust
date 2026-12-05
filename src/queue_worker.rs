use std::env;
use std::fmt;
use std::process::Command;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobError {
    PatientDataInvalid,
    AppointmentProviderUnavailable,
    RetryExhausted,
}

#[derive(Debug)]
pub enum InfraiError {
    Transport(String),
    Api { code: String, message: String, status: u16 },
    Decode(String),
}

impl fmt::Display for InfraiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(message) => write!(f, "transport error: {message}"),
            Self::Api { code, message, status } => write!(f, "api error {status} {code}: {message}"),
            Self::Decode(message) => write!(f, "response decode error: {message}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppointmentJob {
    pub appointment_id: String,
    pub patient_reference: String,
    pub failure: JobError,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Disposition {
    Acknowledged { notification: String },
    DeadLettered { notification: String },
}

pub fn decide(job: &AppointmentJob) -> Disposition {
    match job.failure {
        JobError::PatientDataInvalid | JobError::RetryExhausted => Disposition::DeadLettered {
            notification: format!(
                "Appointment {} needs staff review; no clinical details were sent to the patient.",
                job.appointment_id
            ),
        },
        JobError::AppointmentProviderUnavailable => Disposition::Acknowledged {
            notification: format!(
                "Appointment {} is being retried; please wait for the next update.",
                job.appointment_id
            ),
        },
    }
}

pub struct QueueClient {
    key: String,
    base_url: String,
}

impl QueueClient {
    pub fn from_environment() -> Result<Self, InfraiError> {
        let key = env::var("INFRAI_API_KEY")
            .map_err(|_| InfraiError::Transport("INFRAI_API_KEY is not set".into()))?;
        Ok(Self { key, base_url: "https://api.infrai.cc".into() })
    }

    pub async fn create_queue(&self, name: &str) -> Result<(), InfraiError> {
        self.call("POST", "/v1/queue/create", &format!(r#"{{"name":"{}"}}"#, escape(name)))
    }

    pub async fn publish(&self, queue: &str, payload: &str) -> Result<(), InfraiError> {
        // queue.publish is the write boundary for a dead-letter event.
        self.call(
            "POST",
            "/v1/queue/publish",
            &format!(r#"{{"queue":"{}","payload":"{}"}}"#, escape(queue), escape(payload)),
        )
    }

    pub async fn ack(&self, queue: &str, message_id: &str) -> Result<(), InfraiError> {
        self.call("POST", "/v1/queue/ack", &format!(r#"{{"queue":"{}","message_id":"{}"}}"#, escape(queue), escape(message_id)))
    }

    fn call(&self, method: &str, path: &str, body: &str) -> Result<(), InfraiError> {
        let output = Command::new("curl")
            .args(["--silent", "--show-error", "--request", method, "--header", &format!("Authorization: Bearer {}", self.key), "--header", "Content-Type: application/json", "--data", body, &format!("{}{}", self.base_url, path), "--write-out", "\n%{http_code}"])
            .output()
            .map_err(|e| InfraiError::Transport(e.to_string()))?;
        if !output.status.success() { return Err(InfraiError::Transport(String::from_utf8_lossy(&output.stderr).into())); }
        let text = String::from_utf8_lossy(&output.stdout);
        let (json, status) = text.rsplit_once('\n').ok_or_else(|| InfraiError::Decode("missing status".into()))?;
        let status = status.parse::<u16>().map_err(|_| InfraiError::Decode("invalid status".into()))?;
        if !json.contains(r#""ok":true"#) {
            let code = extract(json, "code").unwrap_or_else(|| "API_ERROR".into());
            let message = extract(json, "message").unwrap_or_else(|| "request rejected".into());
            return Err(InfraiError::Api { code, message, status });
        }
        Ok(())
    }
}

pub async fn process(job: &AppointmentJob, client: &QueueClient, source_queue: &str, dead_queue: &str) -> Result<Disposition, InfraiError> {
    let disposition = decide(job);
    let event = format!("appointment_id={};notification={}", job.appointment_id, match &disposition { Disposition::Acknowledged { notification } | Disposition::DeadLettered { notification } => notification });
    match &disposition {
        Disposition::Acknowledged { .. } => client.ack(source_queue, &job.appointment_id).await?,
        Disposition::DeadLettered { .. } => {
            client.publish(dead_queue, &event).await?;
            client.ack(source_queue, &job.appointment_id).await?;
        }
    }
    Ok(disposition)
}

fn escape(value: &str) -> String { value.replace('\\', "\\\\").replace('"', "\\\"") }
fn extract(json: &str, key: &str) -> Option<String> { let marker = format!(r#""{}":"#, key); let start = json.find(&marker)? + marker.len(); Some(json[start..].split('"').next()?.to_string()) }

fn main() {
    let job = AppointmentJob { appointment_id: "apt-1042".into(), patient_reference: "patient-ref-7".into(), failure: JobError::RetryExhausted };
    println!("{:?}", decide(&job));
    if env::var("INFRAI_API_KEY").is_ok() {
        let client = QueueClient::from_environment().expect("key was checked");
        let _ = client;
        println!("queue_worker ready for appointment {}", job.appointment_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_exhaustion_is_dead_lettered_without_patient_details() {
        let job = AppointmentJob { appointment_id: "apt-test".into(), patient_reference: "private-ref".into(), failure: JobError::RetryExhausted };
        assert_eq!(decide(&job), Disposition::DeadLettered { notification: "Appointment apt-test needs staff review; no clinical details were sent to the patient.".into() });
    }
}
