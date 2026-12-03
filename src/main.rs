use std::{
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use futures::future;
use sunspec_models::models::{Error as ModelError, Model, Model1, Model213, Models};
use sunspec_models::models::{Model160, Model160Block};
use tokio::net::TcpListener;
use tokio::time::{self, Instant, MissedTickBehavior};
use tokio_modbus::{
    prelude::*,
    server::tcp::{accept_tcp_connection, Server},
};

#[derive(Debug, Clone)]
pub struct Sunspec {
    device: Models,
}

impl Sunspec {
    fn new() -> Sunspec {
        let common = Model1 {
            mn: "Manufactor".into(),
            md: "Model".into(),
            opt: "Options".into(),
            sn: "ABCD1234".into(),
            ..Default::default()
        };
        let meter = Model213 {
            a: 8.5,
            hz: 60.05,
            pf: 0.92,
            ..Default::default()
        };
        let mut model160 = Model160::default();
        model160.blocks.push(Model160Block { dca: 125, ..Default::default() });
        model160.blocks.push(Model160Block { dca: 130, ..Default::default() });
        let device = Models {
            models: vec![common.into(), meter.into(), model160.into()],
        };

        Sunspec { device }
    }
}

struct Service {
    models: Arc<Mutex<Sunspec>>,
}

impl Service {
    fn new(data: Arc<Mutex<Sunspec>>) -> Self {
        Self { models: data }
    }

    fn lock_models(&self) -> Result<MutexGuard<'_, Sunspec>, Exception> {
        self.models.lock().map_err(|error| {
            drop(error);
            eprintln!("SunSpec model mutex is poisoned");
            Exception::ServerDeviceFailure
        })
    }
}

impl tokio_modbus::server::Service for Service {
    type Request = SlaveRequest;
    type Response = Response;
    type Error = std::io::Error;
    type Future = future::Ready<Result<Self::Response, Self::Error>>;

    fn call(&self, req: Self::Request) -> Self::Future {
        println!("Responding request of unit id: {}", req.slave);
        let response = (|| -> Result<Response, Exception> {
            match &req.request {
                Request::ReadHoldingRegisters(addr, cnt) => {
                    if !(1..=125).contains(cnt) {
                        return Err(Exception::IllegalDataValue);
                    }
                    let result = {
                        let models = self.lock_models()?;
                        models.device.read_registers(*addr, *cnt)
                    };
                    let registers = result.map_err(model_error)?;
                    println!("Read Holding Registers - Addr: {} - cnt: {}", addr, cnt);
                    Ok(Response::ReadHoldingRegisters(registers))
                }
                Request::WriteMultipleRegisters(addr, regs) => {
                    if !(1..=123).contains(&regs.len()) {
                        return Err(Exception::IllegalDataValue);
                    }
                    let result = {
                        let mut models = self.lock_models()?;
                        models.device.write_registers(*addr, regs)
                    };
                    result.map_err(model_error)?;
                    println!(
                        "Write Multiple Registers - Addr: {} - cnt: {}",
                        addr,
                        regs.len()
                    );
                    Ok(Response::WriteMultipleRegisters(*addr, regs.len() as u16))
                }
                _ => Err(Exception::IllegalFunction),
            }
        })();
        future::ready(match response {
            Ok(response) => Ok(response),
            Err(error) => error_response(&req.request, error),
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket_addr = "127.0.0.1:5502".parse().unwrap();

    let data: Arc<Mutex<Sunspec>> = Arc::new(Mutex::new(Sunspec::new()));
    tokio::select! {
        result = server_context(socket_addr, Arc::clone(&data)) => result?,
        result = simulate_current(Arc::clone(&data)) => result?,
    }
    Ok(())
}

async fn server_context(socket_addr: SocketAddr, data: Arc<Mutex<Sunspec>>) -> anyhow::Result<()> {
    println!("Starting up server on {socket_addr}");
    let listener = TcpListener::bind(socket_addr).await?;
    let server = Server::new(listener);
    let new_service = |_socket_addr| Ok(Some(Service::new(Arc::clone(&data))));
    let on_connected = |stream, socket_addr| async move {
        accept_tcp_connection(stream, socket_addr, new_service)
    };
    let on_process_error = |err| {
        eprintln!("{err}");
    };
    server.serve(&on_connected, on_process_error).await?;
    Ok(())
}

async fn simulate_current(data: Arc<Mutex<Sunspec>>) -> anyhow::Result<()> {
    let period = Duration::from_secs(1);
    let mut interval = time::interval_at(Instant::now() + period, period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        interval.tick().await;
        let mut sunspec = data
            .lock()
            .map_err(|_| anyhow::anyhow!("SunSpec model mutex is poisoned"))?;
        let meter = sunspec
            .device
            .models
            .iter_mut()
            .find_map(|model| match model {
                Model::Model213(meter) => Some(meter),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("Model 213 is not configured"))?;
        meter.a += 0.1;
        //if meter.a == 10.0 {
        if meter.a >= 10.0 && meter.a < 10.1 {
            meter.va = 0.5;
        }else if meter.a > 10.0 {
            meter.va += 0.5;
        }
    }
}

fn error_response(req: &Request, exc: Exception) -> std::io::Result<Response> {
    Ok(Response::Custom(
        req2functioncode(req) | 0x80,
        vec![exc as u8],
    ))
}

fn req2functioncode(req: &Request) -> u8 {
    match *req {
        Request::ReadCoils(_, _) => 0x01,
        Request::ReadDiscreteInputs(_, _) => 0x02,
        Request::WriteSingleCoil(_, _) => 0x05,
        Request::WriteMultipleCoils(_, _) => 0x0F,
        Request::ReadInputRegisters(_, _) => 0x04,
        Request::ReadHoldingRegisters(_, _) => 0x03,
        Request::WriteSingleRegister(_, _) => 0x06,
        Request::WriteMultipleRegisters(_, _) => 0x10,
        Request::ReadWriteMultipleRegisters(_, _, _, _) => 0x17,
        Request::Custom(code, _) => code,
        _ => 0x00,
    }
}

#[repr(u8)]
#[allow(unused)]
enum Exception {
    IllegalFunction = 0x01,
    IllegalDataAddress = 0x02,
    IllegalDataValue = 0x03,
    ServerDeviceFailure = 0x04,
    Acknowledge = 0x05,
    ServerDeviceBusy = 0x06,
    MemoryParityError = 0x08,
    GatewayPathUnavailable = 0x0A,
    GatewayTargetDevice = 0x0B,
}

fn model_error(error: ModelError) -> Exception {
    match error {
        ModelError::InvalidAddress | ModelError::ReadOnlyPoint(_) => Exception::IllegalDataAddress,
        ModelError::PartialPoint | ModelError::InvalidString(_) => Exception::IllegalDataValue,
        ModelError::LengthOverflow | ModelError::InvalidLayout(_) => {
            eprintln!("SunSpec model error: {error}");
            Exception::ServerDeviceFailure
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_modbus::server::Service as _;

    fn call(service: &Service, request: Request) -> Response {
        futures::executor::block_on(service.call(SlaveRequest { slave: 1, request })).unwrap()
    }

    #[test]
    fn reads_models_without_changing_current() {
        let service = Service::new(Arc::new(Mutex::new(Sunspec::new())));
        let registers = service
            .models
            .lock()
            .unwrap()
            .device
            .to_registers()
            .unwrap();

        assert_eq!(&registers[..2], &[0x5375, 0x6E53]);
        assert_eq!(&registers[2..4], &[1, 66]);
        assert_eq!(&registers[70..72], &[213, 124]);
        assert_eq!(&registers[196..], &[0xFFFF, 0]);
        assert_eq!(registers.len(), 198);
        assert_eq!(&registers[4..9], &[0x4d61, 0x6e75, 0x6661, 0x6374, 0x6f72]);
        assert_eq!(&registers[52..56], &[0x4142, 0x4344, 0x3132, 0x3334]);
        let hz = 60.05_f32.to_bits();
        let pf = 0.92_f32.to_bits();
        assert_eq!(&registers[96..98], &[(hz >> 16) as u16, hz as u16]);
        assert_eq!(&registers[122..124], &[(pf >> 16) as u16, pf as u16]);

        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40070, 4)),
            Response::ReadHoldingRegisters(vec![213, 124, 0x4148, 0])
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40072, 2)),
            Response::ReadHoldingRegisters(vec![0x4148, 0])
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40197, 2)),
            Response::Custom(0x83, vec![0x02])
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40072, 2)),
            Response::ReadHoldingRegisters(vec![0x4148, 0])
        );
    }

    #[tokio::test]
    async fn simulates_current_periodically_without_requests() {
        let data = Arc::new(Mutex::new(Sunspec::new()));
        let start = Instant::now();
        let simulation = tokio::spawn(simulate_current(Arc::clone(&data)));

        time::timeout(Duration::from_secs(4), async {
            for tick in 1..=2 {
                loop {
                    let current = {
                        let sunspec = data.lock().unwrap();
                        match &sunspec.device.models[1] {
                            Model::Model213(meter) => meter.a,
                            _ => panic!("Model 213 is not configured"),
                        }
                    };
                    let expected = if tick == 1 {
                        12.5_f32 + 0.1
                    } else {
                        12.5_f32 + 0.1 + 0.1
                    };
                    if current == expected {
                        assert!(start.elapsed() >= Duration::from_secs(tick));
                        break;
                    }
                    time::sleep(Duration::from_millis(10)).await;
                }
            }
        })
        .await
        .expect("current should change once per second");

        let current = (12.5_f32 + 0.1 + 0.1).to_bits();
        let service = Service::new(Arc::clone(&data));
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40072, 2)),
            Response::ReadHoldingRegisters(vec![(current >> 16) as u16, current as u16])
        );
        simulation.abort();
        assert!(simulation.await.unwrap_err().is_cancelled());
    }

    #[test]
    fn writes_writable_points_and_rejects_invalid_writes() {
        let service = Service::new(Arc::new(Mutex::new(Sunspec::new())));
        assert_eq!(
            call(
                &service,
                Request::WriteMultipleRegisters(40068, vec![0x1234])
            ),
            Response::WriteMultipleRegisters(40068, 1)
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40068, 1)),
            Response::ReadHoldingRegisters(vec![0x1234])
        );
        assert_eq!(
            call(&service, Request::WriteMultipleRegisters(40004, vec![0])),
            Response::Custom(0x90, vec![0x03])
        );
        assert_eq!(
            call(&service, Request::WriteMultipleRegisters(40068, vec![0, 0])),
            Response::Custom(0x90, vec![0x02])
        );
        assert_eq!(
            call(&service, Request::WriteMultipleRegisters(40198, vec![0])),
            Response::Custom(0x90, vec![0x02])
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40068, 1)),
            Response::ReadHoldingRegisters(vec![0x1234])
        );
    }

    #[test]
    fn validates_modbus_register_counts() {
        let service = Service::new(Arc::new(Mutex::new(Sunspec::new())));

        assert!(matches!(
            call(&service, Request::ReadHoldingRegisters(40000, 125)),
            Response::ReadHoldingRegisters(registers) if registers.len() == 125
        ));
        for count in [0, 126] {
            assert_eq!(
                call(&service, Request::ReadHoldingRegisters(40000, count)),
                Response::Custom(0x83, vec![0x03])
            );
        }

        for count in [0, 124] {
            assert_eq!(
                call(
                    &service,
                    Request::WriteMultipleRegisters(40068, vec![0; count])
                ),
                Response::Custom(0x90, vec![0x03])
            );
        }
        assert_eq!(
            call(
                &service,
                Request::WriteMultipleRegisters(40198, vec![0; 123])
            ),
            Response::Custom(0x90, vec![0x02])
        );
    }

    #[test]
    fn reports_poisoned_mutex_as_server_failure() {
        let data = Arc::new(Mutex::new(Sunspec::new()));
        let poisoned_data = Arc::clone(&data);
        assert!(std::thread::spawn(move || {
            let _guard = poisoned_data.lock().unwrap();
            panic!("poison mutex for test");
        })
        .join()
        .is_err());
        let service = Service::new(data);

        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40000, 1)),
            Response::Custom(0x83, vec![0x04])
        );
        assert_eq!(
            call(&service, Request::WriteMultipleRegisters(40068, vec![1])),
            Response::Custom(0x90, vec![0x04])
        );
    }
}
