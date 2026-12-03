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
        model160.blocks.push(Model160Block {
            dca: 125,
            ..Default::default()
        });
        model160.blocks.push(Model160Block {
            dca: 130,
            ..Default::default()
        });
        let device = Models {
            models: vec![common.into(), model160.into(), meter.into()],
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

    fn lock_models(&self) -> Result<MutexGuard<'_, Sunspec>, ExceptionCode> {
        self.models.lock().map_err(|error| {
            drop(error);
            eprintln!("SunSpec model mutex is poisoned");
            ExceptionCode::ServerDeviceFailure
        })
    }
}

impl tokio_modbus::server::Service for Service {
    type Request = SlaveRequest<'static>;
    type Response = Response;
    type Exception = ExceptionCode;
    type Future = future::Ready<Result<Self::Response, Self::Exception>>;

    fn call(&self, req: Self::Request) -> Self::Future {
        println!("Responding request of unit id: {}", req.slave);
        let response = (|| -> Result<Response, ExceptionCode> {
            match &req.request {
                Request::ReadHoldingRegisters(addr, cnt) => {
                    if !(1..=125).contains(cnt) {
                        return Err(ExceptionCode::IllegalDataValue);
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
                        return Err(ExceptionCode::IllegalDataValue);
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
                _ => Err(ExceptionCode::IllegalFunction),
            }
        })();
        future::ready(response)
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
        } else if meter.a > 10.0 {
            meter.va += 0.5;
        }
    }
}

fn model_error(error: ModelError) -> ExceptionCode {
    match error {
        ModelError::InvalidAddress | ModelError::ReadOnlyPoint(_) => {
            ExceptionCode::IllegalDataAddress
        }
        ModelError::PartialPoint | ModelError::InvalidString(_) => ExceptionCode::IllegalDataValue,
        ModelError::LengthOverflow | ModelError::InvalidLayout(_) => {
            eprintln!("SunSpec model error: {error}");
            ExceptionCode::ServerDeviceFailure
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio_modbus::server::Service as _;

    fn call(service: &Service, request: Request<'static>) -> Result<Response, ExceptionCode> {
        futures::executor::block_on(service.call(SlaveRequest { slave: 1, request }))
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
        assert_eq!(&registers[70..72], &[160, 48]);
        assert_eq!(&registers[120..122], &[213, 124]);
        assert_eq!(&registers[246..], &[0xFFFF, 0]);
        assert_eq!(registers.len(), 248);
        assert_eq!(&registers[4..9], &[0x4d61, 0x6e75, 0x6661, 0x6374, 0x6f72]);
        assert_eq!(&registers[52..56], &[0x4142, 0x4344, 0x3132, 0x3334]);
        let hz = 60.05_f32.to_bits();
        let pf = 0.92_f32.to_bits();
        assert_eq!(&registers[146..148], &[(hz >> 16) as u16, hz as u16]);
        assert_eq!(&registers[172..174], &[(pf >> 16) as u16, pf as u16]);

        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40070, 2)),
            Ok(Response::ReadHoldingRegisters(vec![160, 48]))
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40120, 4)),
            Ok(Response::ReadHoldingRegisters(vec![213, 124, 0x4108, 0]))
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40122, 2)),
            Ok(Response::ReadHoldingRegisters(vec![0x4108, 0]))
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40247, 2)),
            Err(ExceptionCode::IllegalDataAddress)
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40122, 2)),
            Ok(Response::ReadHoldingRegisters(vec![0x4108, 0]))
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
                        sunspec
                            .device
                            .models
                            .iter()
                            .find_map(|model| match model {
                                Model::Model213(meter) => Some(meter.a),
                                _ => None,
                            })
                            .expect("Model 213 is not configured")
                    };
                    let expected = if tick == 1 {
                        8.5_f32 + 0.1
                    } else {
                        8.5_f32 + 0.1 + 0.1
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

        let current = (8.5_f32 + 0.1 + 0.1).to_bits();
        let service = Service::new(Arc::clone(&data));
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40122, 2)),
            Ok(Response::ReadHoldingRegisters(vec![
                (current >> 16) as u16,
                current as u16
            ]))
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
                Request::WriteMultipleRegisters(40068, vec![0x1234].into())
            ),
            Ok(Response::WriteMultipleRegisters(40068, 1))
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40068, 1)),
            Ok(Response::ReadHoldingRegisters(vec![0x1234]))
        );
        assert_eq!(
            call(
                &service,
                Request::WriteMultipleRegisters(40004, vec![0].into())
            ),
            Err(ExceptionCode::IllegalDataValue)
        );
        assert_eq!(
            call(
                &service,
                Request::WriteMultipleRegisters(40068, vec![0, 0].into())
            ),
            Err(ExceptionCode::IllegalDataAddress)
        );
        assert_eq!(
            call(
                &service,
                Request::WriteMultipleRegisters(40248, vec![0].into())
            ),
            Err(ExceptionCode::IllegalDataAddress)
        );
        assert_eq!(
            call(&service, Request::ReadHoldingRegisters(40068, 1)),
            Ok(Response::ReadHoldingRegisters(vec![0x1234]))
        );
    }

    #[test]
    fn validates_modbus_register_counts() {
        let service = Service::new(Arc::new(Mutex::new(Sunspec::new())));

        assert!(matches!(
            call(&service, Request::ReadHoldingRegisters(40000, 125)),
            Ok(Response::ReadHoldingRegisters(registers)) if registers.len() == 125
        ));
        for count in [0, 126] {
            assert_eq!(
                call(&service, Request::ReadHoldingRegisters(40000, count)),
                Err(ExceptionCode::IllegalDataValue)
            );
        }

        for count in [0, 124] {
            assert_eq!(
                call(
                    &service,
                    Request::WriteMultipleRegisters(40068, vec![0; count].into())
                ),
                Err(ExceptionCode::IllegalDataValue)
            );
        }
        assert_eq!(
            call(
                &service,
                Request::WriteMultipleRegisters(40248, vec![0; 123].into())
            ),
            Err(ExceptionCode::IllegalDataAddress)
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
            Err(ExceptionCode::ServerDeviceFailure)
        );
        assert_eq!(
            call(
                &service,
                Request::WriteMultipleRegisters(40068, vec![1].into())
            ),
            Err(ExceptionCode::ServerDeviceFailure)
        );
    }

    #[tokio::test]
    async fn tcp_server_encodes_successes_and_exceptions() {
        async fn exchange(stream: &mut TcpStream, pdu: &[u8]) -> Vec<u8> {
            let length = u16::try_from(pdu.len() + 1).unwrap();
            let mut request = vec![0, 1, 0, 0];
            request.extend(length.to_be_bytes());
            request.push(1);
            request.extend(pdu);
            stream.write_all(&request).await.unwrap();

            let mut header = [0; 7];
            stream.read_exact(&mut header).await.unwrap();
            assert_eq!(&header[..4], &[0, 1, 0, 0]);
            assert_eq!(header[6], 1);
            let length = u16::from_be_bytes([header[4], header[5]]);
            let mut response = vec![0; usize::from(length - 1)];
            stream.read_exact(&mut response).await.unwrap();
            response
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let data = Arc::new(Mutex::new(Sunspec::new()));
        let server = tokio::spawn(async move {
            let server = Server::new(listener);
            let new_service = |_addr| Ok(Some(Service::new(Arc::clone(&data))));
            let on_connected =
                |stream, addr| async move { accept_tcp_connection(stream, addr, new_service) };
            server.serve(&on_connected, |err| eprintln!("{err}")).await
        });

        time::timeout(Duration::from_secs(5), async {
            let mut stream = TcpStream::connect(address).await.unwrap();
            assert_eq!(
                exchange(&mut stream, &[0x03, 0x9c, 0x40, 0, 2]).await,
                &[0x03, 4, 0x53, 0x75, 0x6e, 0x53]
            );
            assert_eq!(
                exchange(&mut stream, &[0x03, 0x9c, 0x86, 0, 2]).await,
                &[0x03, 4, 0, 160, 0, 48]
            );
            assert_eq!(
                exchange(&mut stream, &[0x03, 0x9c, 0xb8, 0, 4]).await,
                &[0x03, 8, 0, 213, 0, 124, 0x41, 0x08, 0, 0]
            );
            assert_eq!(
                exchange(&mut stream, &[0x10, 0x9c, 0x84, 0, 1, 2, 0x12, 0x34]).await,
                &[0x10, 0x9c, 0x84, 0, 1]
            );
            assert_eq!(
                exchange(&mut stream, &[0x03, 0x9c, 0x84, 0, 1]).await,
                &[0x03, 2, 0x12, 0x34]
            );
            assert_eq!(
                exchange(&mut stream, &[0x03, 0x9c, 0x40, 0, 126]).await,
                &[0x83, 0x03]
            );
            assert_eq!(
                exchange(&mut stream, &[0x16, 0x9c, 0x84, 0, 0, 0, 0]).await,
                &[0x96, 0x01]
            );
        })
        .await
        .expect("Modbus TCP exchange timed out");

        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
}
