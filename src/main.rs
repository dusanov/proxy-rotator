use reqwest::Client;
use select::document::Document;
use select::predicate::Name;
use rand::seq::SliceRandom;
use tokio::time::{Duration};
use std::sync::Arc;
use tokio::sync::{Mutex, watch};
use std::io::{self, BufRead};
use std::io::Write;

#[derive(Debug)]
struct MyProxy {
    ip: String,
    port: String,
}

async fn fetch_proxies() -> Result<Vec<MyProxy>, Box<dyn std::error::Error>> {
    let url = "https://sslproxies.org/";
    let client = Client::new();

    let response = client.get(url).send().await?;
    let text = response.text().await?;

    let document = Document::from(text.as_str());

    let mut proxies = Vec::new();

    for element in document.find(Name("tr")) {
        let mut tds = element.find(Name("td"));
        let ip = match tds.next() {
            Some(td) => td.text(),
            None => continue,
        };
        let port = match tds.next() {
            Some(td) => td.text(),
            None => continue,
        };

        proxies.push(MyProxy {
            ip: ip.to_string(),
            port: port.to_string(),
        });
    }

    Ok(proxies)
}


#[derive(Debug, Clone)]
struct SharedState {
    proxies: Arc<Mutex<Vec<MyProxy>>>,
}

async fn proxy_loop(
    state: SharedState,
    stop_rx: watch::Receiver<bool>,
) {
    loop {
        // Check for stop signal
        if *stop_rx.borrow() {
            println!("Stopping proxy loop...");
            break;
        }

        let proxies = state.proxies.lock().await;
        if proxies.is_empty() {
            println!("No proxies available. Use 'refresh' to fetch proxies.");
            drop(proxies);
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }
        let random_proxy = proxies.choose(&mut rand::thread_rng()).unwrap();
        let proxy_url = format!("http://{}:{}", random_proxy.ip, random_proxy.port);

        let client_result = (|| {
            Client::builder()
                .proxy(reqwest::Proxy::http(&proxy_url)?)
                .timeout(Duration::from_secs(4))
                .connect_timeout(Duration::from_secs(4))
                .build()
        })();

        match client_result {
            Ok(client) => {
                println!("Proxy: {}", proxy_url);

                let url = "http://ipinfo.io/ip";
                let resp_result = client.get(url)
                    .send()
                    .await;

                match resp_result {
                    Ok(resp) => {
                        let text = resp.text().await.unwrap_or_else(|_| "<failed to read body>".to_string());
                        println!("IP: {}", text.trim());

                        //Do shit here
                    },
                    Err(e) => println!("Failed to fetch IP: {}", e),                    
                }
            }
            Err(e) => {
                println!("Failed to build client: {}", e);
            }
        }

        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proxies = Arc::new(Mutex::new(Vec::new()));
    let state = SharedState {
        proxies: proxies.clone(),
    };

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut loop_handle: Option<tokio::task::JoinHandle<()>> = None;
    let mut running = false;

    println!("Commands: refresh | start | stop | exit");
    let stdin = io::stdin();
    let mut stdout = io::stdout();

    loop {
        let status = if running { "Running" } else { "Stopped" };
        print!("[{}]> ", status);
        stdout.flush().unwrap();

        let mut input = String::new();
        if stdin.lock().read_line(&mut input).is_err() {
            println!("\nFailed to read input. Exiting.");
            break;
        }
        let cmd = input.trim().to_lowercase();

        match cmd.as_str() {
            "refresh" => {
                println!("Fetching proxies...");
                match fetch_proxies().await {
                    Ok(new_proxies) => {
                        let mut lock = proxies.lock().await;
                        *lock = new_proxies;
                        println!("Proxies refreshed: {}", lock.len());
                    }
                    Err(e) => println!("Failed to fetch proxies: {}", e),
                }
            }
            "start" => {
                if running {
                    println!("Loop already running.");
                } else {
                    stop_tx.send_replace(false);
                    let state_clone = state.clone();
                    let stop_rx_clone = stop_rx.clone();
                    loop_handle = Some(tokio::spawn(async move {
                        proxy_loop(state_clone, stop_rx_clone).await;
                    }));
                    running = true;
                    println!("Started proxy loop.");
                }
            }
            "stop" => {
                if running {
                    stop_tx.send_replace(true);
                    if let Some(handle) = loop_handle.take() {
                        handle.await.ok();
                    }
                    running = false;
                    println!("Stopped proxy loop.");
                } else {
                    println!("Loop not running.");
                }
            }
            "exit" => {
                if running {
                    stop_tx.send_replace(true);
                    if let Some(handle) = loop_handle.take() {
                        handle.await.ok();
                    }
                }
                println!("Exiting.");
                break;
            }
            "" => continue,
            _ => println!("Unknown command: {}", cmd),
        }
    }

    Ok(())
}