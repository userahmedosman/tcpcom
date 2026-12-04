use std::collections::HashMap;
use std::io::{Write};
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use miniserver::*;

type Clients = Arc<Mutex<HashMap<String, Arc<Mutex<TcpStream>>>>>;

fn handle_client(stream: TcpStream, client_id:String, target_id:String, clients:Clients) -> std::io::Result<()> {
    // let  writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);

    let mut message = String::new();

   

    loop {
        message.clear();

        let bytes_read = reader.read_line(&mut message)?;

        if bytes_read == 0 {
            println!("{client_id} Client disconnected");
            break;
        }
        let recipient = {
            let  clients = clients.lock().unwrap(); 
            clients.get(&target_id).cloned()
        };

        match recipient {
            Some(recipient)=>{
                let mut writer = recipient.lock().unwrap();
                writer.write_all(format!("{client_id}: {message}").as_bytes())?;
                writer.flush()?;
            }
            None =>{
                println!("Recipient {target_id} is not connected!");
            }
        }

    }

    Ok(())
}

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;
    println!("Server listening on 127.0.0.1:7878");
    let pool = ThreadPool::new(4);
    let clients:Clients = Arc::new(Mutex::new(HashMap::new()));
    let mut client_counter = 0;
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                client_counter+=1;

                if client_counter > 2{
                    println!("only two clients are allowed");
                    continue;
                }
                let (client_id, target_id) = if client_counter == 1{
                    ("C1".to_string(), "C2".to_string())
                }else{
                    ("C2".to_string(), "C1".to_string())
                };
                let writer = Arc::new(Mutex::new(stream.try_clone()?));
                clients.lock().unwrap().insert(client_id.clone(), writer);

                println!("Registered: {client_id}");
               
                let clients_for_thread = Arc::clone(&clients);
                pool.execute(move || {
                    if let Err(err) = handle_client(stream, client_id, target_id, clients_for_thread) {
                    eprintln!("Client error: {err}");
                    }
                });
                    
            }
            Err(err) => {
                eprintln!("Connection failed: {err}");
            }
        }
    }

    Ok(())
}