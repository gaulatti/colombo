use std::{
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Database {
    url: String,
    schema: String,
    admin: sqlx::PgPool,
    pool: sqlx::PgPool,
}
impl Database {
    async fn new() -> Self {
        let database = std::env::var("COLOMBO_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://colombo:colombo@127.0.0.1:55436/colombo".into());
        let admin = sqlx::PgPool::connect(&database).await.unwrap();
        let schema = format!("runtime_{}", uuid::Uuid::new_v4().simple());
        // Only a generated UUID enters this SQL identifier.
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut url = url::Url::parse(&database).unwrap();
        url.query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let pool = sqlx::PgPool::connect(url.as_str()).await.unwrap();
        Self {
            url: url.into(),
            schema,
            admin,
            pool,
        }
    }
    async fn close(self) {
        self.pool.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            self.schema
        )))
        .execute(&self.admin)
        .await
        .unwrap();
        self.admin.close().await;
    }
}

struct Runtime {
    child: Child,
    _temp: tempfile::TempDir,
}
impl Runtime {
    fn start(database: &Database, settings: &[(&str, &str)]) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_colombo"));
        command
            .current_dir(temp.path())
            .env_clear()
            .env("DATABASE_URL", &database.url)
            .env("COLOMBO_FTP_ENABLED", "false")
            .env("COLOMBO_SPOOL_PATH", temp.path().join("spool"))
            .env("TMPDIR", temp.path())
            .env("PORT", "0")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Ok(profile) = std::env::var("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        for (key, value) in settings {
            command.env(key, value);
        }
        Self {
            child: command.spawn().unwrap(),
            _temp: temp,
        }
    }
    fn wait(&mut self) -> std::process::ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "runtime did not exit within deadline"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
impl Drop for Runtime {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[tokio::test]
async fn invalid_configuration_exits_without_starting_listeners() {
    let database = Database::new().await;
    for settings in [
        vec![("PORT", "invalid")],
        vec![("COLOMBO_FTP_PORT", "invalid")],
        vec![("COLOMBO_FTP_ENABLED", "maybe")],
        vec![("FLYWAY_ENABLED", "maybe")],
        vec![("COLOMBO_FTPS_CERTIFICATE_PATH", "missing")],
        vec![("COLOMBO_FTPS_PRIVATE_KEY_PATH", "missing")],
        vec![("COLOMBO_METRICS_TOKEN", "short")],
        vec![("COLOMBO_FTP_PASSIVE_PORTS", "bad-range")],
        vec![("DATABASE_URL", "invalid")],
        vec![
            ("COLOMBO_FTP_ENABLED", "true"),
            ("COLOMBO_FTPS_CERTIFICATE_PATH", "missing"),
            ("COLOMBO_FTPS_PRIVATE_KEY_PATH", "missing"),
        ],
        vec![("COLOMBO_SPOOL_PATH", ""), ("PORT", "invalid")],
        vec![
            ("COLOMBO_FTP_ENABLED", ""),
            ("colombo.ftp.enabled", "maybe"),
        ],
    ] {
        assert!(
            !Runtime::start(&database, &settings).wait().success(),
            "accepted invalid config {settings:?}"
        );
    }
    let occupied = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = occupied.local_addr().unwrap().port().to_string();
    for ftp in ["false", "true"] {
        assert!(
            !Runtime::start(&database, &[("PORT", &port), ("COLOMBO_FTP_ENABLED", ftp)])
                .wait()
                .success()
        );
    }
    database.close().await;
}

#[tokio::test]
async fn http_process_starts_serves_and_shuts_down_cleanly() {
    let database = Database::new().await;
    for ftp_mode in ["disabled", "plain", "tls"] {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port().to_string();
        drop(listener);
        let certificate_dir = tempfile::tempdir().unwrap();
        let certificate = certificate_dir.path().join("cert.pem");
        let key = certificate_dir.path().join("key.pem");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ftp_port = listener.local_addr().unwrap().port().to_string();
        drop(listener);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let passive_port = listener.local_addr().unwrap().port().to_string();
        drop(listener);
        let passive_range = format!("{passive_port}-{passive_port}");
        let mut settings: Vec<(&str, &str)> = vec![
            ("PORT", &port),
            ("COLOMBO_METRICS_TOKEN", "long-local-metrics-token"),
            ("RUST_LOG", "info"),
        ];
        if ftp_mode != "disabled" {
            settings.extend([
                ("COLOMBO_FTP_ENABLED", "true"),
                ("COLOMBO_FTP_PORT", ftp_port.as_str()),
                ("COLOMBO_FTP_PASSIVE_PORTS", passive_range.as_str()),
            ]);
        }
        if ftp_mode == "tls" {
            assert!(
                Command::new("openssl")
                    .args([
                        "req",
                        "-x509",
                        "-newkey",
                        "rsa:2048",
                        "-nodes",
                        "-days",
                        "1",
                        "-subj",
                        "/CN=localhost",
                        "-keyout"
                    ])
                    .arg(&key)
                    .arg("-out")
                    .arg(&certificate)
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .unwrap()
                    .success()
            );
            settings.extend([
                (
                    "COLOMBO_FTPS_CERTIFICATE_PATH",
                    certificate.to_str().unwrap(),
                ),
                ("COLOMBO_FTPS_PRIVATE_KEY_PATH", key.to_str().unwrap()),
                ("COLOMBO_FTP_PASSIVE_EXTERNAL_ADDRESS", "127.0.0.1"),
            ]);
        }
        let mut runtime = Runtime::start(&database, &settings);
        let client = reqwest::Client::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(response) = client
                .get(format!("http://127.0.0.1:{port}/actuator/health"))
                .send()
                .await
            {
                assert!(response.status().is_success());
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(20));
        }
        if ftp_mode != "disabled" {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
            let socket = tokio::net::TcpStream::connect(format!("127.0.0.1:{ftp_port}"))
                .await
                .unwrap();
            let mut socket = tokio::io::BufReader::new(socket);
            let mut greeting = String::new();
            socket.read_line(&mut greeting).await.unwrap();
            assert!(greeting.starts_with("220"));
            socket.get_mut().write_all(b"QUIT\r\n").await.unwrap();
            let mut response = String::new();
            socket.read_line(&mut response).await.unwrap();
            assert!(response.starts_with("221"));
        }
        assert!(
            Command::new("/bin/kill")
                .args(["-INT", &runtime.child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        assert!(runtime.wait().success());
    }
    database.close().await;
}

#[tokio::test]
async fn unavailable_temporary_storage_rejects_authenticated_uploads() {
    let database = Database::new().await;
    let pool = &database.pool;
    sqlx::migrate!("./migrations").run(pool).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mock = tokio::spawn(async move {
        axum::serve(listener,axum::Router::new().route("/validate",axum::routing::post(||async {axum::Json(serde_json::json!({"assignmentId":"runtime-fixture","upload":{"accessKeyId":"access","secretAccessKey":"secret","sessionToken":"token","region":"us-east-1","bucket":"uploads","keyPrefix":"runtime-fixture","expiresAt":"2099-01-01T00:00:00Z"}}))}))).await.unwrap()
    });
    sqlx::query("INSERT INTO tenants(name,ftp_username,api_key,validation_endpoint,photo_endpoint) VALUES ('Runtime fixture','runtime-fixture','fictional-key',$1,$1)")
        .bind(format!("{url}/validate")).execute(pool).await.unwrap();
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = socket.local_addr().unwrap().port().to_string();
    drop(socket);
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    let mut runtime = Runtime::start(
        &database,
        &[("PORT", &port), ("TMPDIR", missing.to_str().unwrap())],
    );
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(response) = client
            .get(format!("http://127.0.0.1:{port}/actuator/health"))
            .send()
            .await
        {
            assert!(response.status().is_success());
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let response=client.post(format!("http://127.0.0.1:{port}/upload")).header("X-Colombo-Username","runtime-fixture").header("X-Colombo-Password","key")
        .header("content-type","multipart/form-data; boundary=test").body("--test\r\nContent-Disposition: form-data; name=\"file\"; filename=\"photo.jpg\"\r\n\r\ncontent\r\n--test--\r\n").send().await.unwrap();
    assert_eq!(response.status(), 500);
    assert!(
        Command::new("/bin/kill")
            .args(["-INT", &runtime.child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(runtime.wait().success());
    let mut accepted_runtime = Runtime::start(
        &database,
        &[
            ("PORT", &port),
            ("AWS_ENDPOINT_URL_S3", &url),
            ("AWS_EC2_METADATA_DISABLED", "true"),
            ("AWS_MAX_ATTEMPTS", "1"),
        ],
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(response) = client
            .get(format!("http://127.0.0.1:{port}/actuator/health"))
            .send()
            .await
        {
            assert!(response.status().is_success());
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let response=client.post(format!("http://127.0.0.1:{port}/upload")).header("X-Colombo-Username","runtime-fixture").header("X-Colombo-Password","key")
        .header("content-type","multipart/form-data; boundary=test").body("--test\r\nContent-Disposition: form-data; name=\"file\"; filename=\"photo.jpg\"\r\n\r\ncontent\r\n--test--\r\n").send().await.unwrap();
    assert_eq!(response.status(), 202);
    let receipt: serde_json::Value = response.json().await.unwrap();
    assert_eq!(receipt["status"], "accepted");
    assert_eq!(receipt["assignment_id"], "runtime-fixture");
    assert!(uuid::Uuid::parse_str(receipt["operation_id"].as_str().unwrap()).is_ok());
    let rejected=client.post(format!("http://127.0.0.1:{port}/upload")).header("X-Colombo-Username","runtime-fixture").header("X-Colombo-Password","key")
        .header("content-type","multipart/form-data; boundary=test").body("--test\r\nContent-Disposition: form-data; name=\"file\"; filename=\"photo.jpg\"\r\n\r\ncontent\r\n--test\r\ninvalid headers\r\n\r\nunclosed").send().await.unwrap();
    assert_eq!(rejected.status(), 400);
    assert!(
        std::fs::read_dir(accepted_runtime._temp.path())
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("colombo-upload-"))
    );
    assert!(
        Command::new("/bin/kill")
            .args(["-INT", &accepted_runtime.child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(accepted_runtime.wait().success());
    mock.abort();
    database.close().await;
}

type FtpLines = tokio::io::BufReader<tokio::net::TcpStream>;

async fn ftp_command(control: &mut FtpLines, command: &str) -> String {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    if !command.is_empty() {
        control
            .get_mut()
            .write_all(format!("{command}\r\n").as_bytes())
            .await
            .unwrap();
    }
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(10), control.read_line(&mut reply))
        .await
        .expect("FTP reply")
        .unwrap();
    reply
}

async fn ftp_login(port: &str, key: &str) -> FtpLines {
    let socket = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    let mut control = tokio::io::BufReader::new(socket);
    assert!(ftp_command(&mut control, "").await.starts_with("220"));
    assert!(
        ftp_command(&mut control, "USER camera")
            .await
            .starts_with("331")
    );
    assert!(
        ftp_command(&mut control, &format!("PASS {key}"))
            .await
            .starts_with("230")
    );
    control
}

async fn ftp_store(control: &mut FtpLines, command: &str) -> tokio::net::TcpStream {
    let reply = ftp_command(control, "PASV").await;
    let endpoint: Vec<u16> = reply[reply.find('(').unwrap() + 1..reply.find(')').unwrap()]
        .split(',')
        .map(|value| value.parse().unwrap())
        .collect();
    let data = tokio::net::TcpStream::connect(("127.0.0.1", endpoint[4] * 256 + endpoint[5]))
        .await
        .unwrap();
    assert!(ftp_command(control, command).await.starts_with("150"));
    data
}

/// Every accepted picture as (assignment, original filename, bytes), sorted.
fn accepted_pictures(spool: &std::path::Path) -> Vec<(String, String, Vec<u8>)> {
    let mut pictures: Vec<_> = std::fs::read_dir(spool.join("operations"))
        .unwrap()
        .map(|entry| {
            let operation = entry.unwrap().path();
            let record: serde_json::Value =
                serde_json::from_slice(&std::fs::read(operation.join("record.json")).unwrap())
                    .unwrap();
            (
                record["assignment_id"].as_str().unwrap().to_owned(),
                record["original_filename"].as_str().unwrap().to_owned(),
                std::fs::read(operation.join("content")).unwrap(),
            )
        })
        .collect();
    pictures.sort();
    pictures
}

/// A running gateway whose fictional CMS uses each key as the assignment ID.
struct CameraServer {
    database: Database,
    mock: tokio::task::JoinHandle<()>,
    runtime: Runtime,
    ftp_port: String,
}
impl CameraServer {
    async fn start() -> Self {
        // The pooled listener binds its whole range, so parallel servers need separate ones.
        static NEXT_PASSIVE_PORT: std::sync::atomic::AtomicU16 =
            std::sync::atomic::AtomicU16::new(42000);
        let passive = NEXT_PASSIVE_PORT.fetch_add(20, std::sync::atomic::Ordering::Relaxed);
        let passive_ports = format!("{passive}-{}", passive + 19);
        let database = Database::new().await;
        sqlx::migrate!("./migrations")
            .run(&database.pool)
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        // The key selects the assignment. Storage answers 503 so accepted bytes stay in the spool.
        let mock = tokio::spawn(async move {
            let router = axum::Router::new()
            .route(
                "/validate",
                axum::routing::post(|body: axum::Json<serde_json::Value>| async move {
                    let assignment = body["key"].as_str().unwrap().to_owned();
                    axum::Json(serde_json::json!({"assignmentId":assignment,"upload":{"accessKeyId":"access","secretAccessKey":"secret","sessionToken":"token","region":"us-east-1","bucket":"uploads","keyPrefix":assignment,"expiresAt":"2099-01-01T00:00:00Z"}}))
                }),
            )
            .fallback(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE });
            axum::serve(listener, router).await.unwrap()
        });
        sqlx::query("INSERT INTO tenants(name,ftp_username,api_key,validation_endpoint,photo_endpoint) VALUES ('Camera fixture','camera','fictional-key',$1,$1)")
        .bind(format!("{url}/validate"))
        .execute(&database.pool)
        .await
        .unwrap();
        let ports: Vec<_> = (0..2)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let port = ports[0].local_addr().unwrap().port().to_string();
        let ftp_port = ports[1].local_addr().unwrap().port().to_string();
        drop(ports);
        let runtime = Runtime::start(
            &database,
            &[
                ("PORT", &port),
                ("COLOMBO_FTP_ENABLED", "true"),
                ("COLOMBO_FTP_PORT", &ftp_port),
                ("COLOMBO_FTP_PASSIVE_PORTS", &passive_ports),
                ("COLOMBO_FTP_PASSIVE_EXTERNAL_ADDRESS", "127.0.0.1"),
                ("AWS_ENDPOINT_URL_S3", &url),
                ("AWS_EC2_METADATA_DISABLED", "true"),
                ("AWS_MAX_ATTEMPTS", "1"),
            ],
        );
        let deadline = Instant::now() + Duration::from_secs(20);
        while tokio::net::TcpStream::connect(format!("127.0.0.1:{ftp_port}"))
            .await
            .is_err()
        {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Self {
            database,
            mock,
            runtime,
            ftp_port,
        }
    }
    fn spool(&self) -> std::path::PathBuf {
        self.runtime._temp.path().join("spool")
    }
    async fn stop(mut self) {
        self.mock.abort();
        self.runtime.child.kill().unwrap();
        self.runtime.wait();
        self.database.close().await;
    }
}

#[tokio::test]
async fn simultaneous_cameras_sending_the_same_filename_keep_their_own_pictures() {
    use tokio::io::AsyncWriteExt;
    let server = CameraServer::start().await;
    let (ftp_port, spool) = (server.ftp_port.clone(), server.spool());

    // Different lengths and bytes, overlapping in time: neither may leak into the other.
    let mut first = ftp_login(&ftp_port, "assignment-a").await;
    let mut second = ftp_login(&ftp_port, "assignment-b").await;
    let (first_picture, second_picture) = (vec![b'a'; 300_000], vec![b'b'; 200_000]);
    let mut first_data = ftp_store(&mut first, "STOR IMG_0001.JPG").await;
    first_data
        .write_all(&first_picture[..150_000])
        .await
        .unwrap();
    let mut second_data = ftp_store(&mut second, "STOR IMG_0001.JPG").await;
    second_data
        .write_all(&second_picture[..100_000])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    first_data
        .write_all(&first_picture[150_000..])
        .await
        .unwrap();
    drop(first_data);
    let first_reply = ftp_command(&mut first, "").await;
    second_data
        .write_all(&second_picture[100_000..])
        .await
        .unwrap();
    drop(second_data);
    let second_reply = ftp_command(&mut second, "").await;
    let accepted = accepted_pictures(&spool);
    for (assignment, _, bytes) in &accepted {
        let own = if assignment == "assignment-a" {
            b'a'
        } else {
            b'b'
        };
        let foreign = bytes.iter().filter(|byte| **byte != own).count();
        assert_eq!(foreign, 0, "{assignment} holds bytes it never sent");
    }
    assert!(first_reply.starts_with("226"), "{first_reply}");
    assert!(second_reply.starts_with("226"), "{second_reply}");
    let summary: Vec<_> = accepted
        .iter()
        .map(|(assignment, name, bytes)| (assignment.as_str(), name.as_str(), bytes.len()))
        .collect();
    assert_eq!(
        summary,
        [
            ("assignment-a", "IMG_0001.JPG", 300_000),
            ("assignment-b", "IMG_0001.JPG", 200_000),
        ]
    );
    assert!(
        accepted[0].2 == first_picture,
        "first picture was corrupted"
    );
    assert!(
        accepted[1].2 == second_picture,
        "second picture was corrupted"
    );

    drop((first, second));
    server.stop().await;
}

#[tokio::test]
async fn camera_sessions_are_private_resumable_and_removed_when_they_end() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let server = CameraServer::start().await;
    let (ftp_port, spool) = (server.ftp_port.clone(), server.spool());
    let ingress = spool.join("ftp-incoming");
    let picture: Vec<u8> = (0..200_000_u32).map(|value| (value % 251) as u8).collect();

    // The destination folder does not have to exist, whichever way the camera asks for it.
    let mut camera = ftp_login(&ftp_port, "assignment-a").await;
    assert!(
        ftp_command(&mut camera, "CWD /DCIM/100CANON")
            .await
            .starts_with("250")
    );
    assert!(
        ftp_command(&mut camera, "MKD extra")
            .await
            .starts_with("257")
    );
    let mut data = ftp_store(&mut camera, "STOR /other/IMG_0002.JPG").await;
    data.write_all(b"in a folder").await.unwrap();
    drop(data);
    assert!(ftp_command(&mut camera, "").await.starts_with("226"));

    // Break the transfer with a connection reset, leaving a partial picture.
    let mut data = ftp_store(&mut camera, "STOR IMG_0001.JPG").await;
    data.write_all(&picture[..100_000]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    data.set_zero_linger().unwrap();
    drop(data);
    let reply = ftp_command(&mut camera, "").await;
    assert!(!reply.starts_with("226"), "{reply}");
    let reply = ftp_command(&mut camera, "SIZE IMG_0001.JPG").await;
    let held: usize = reply.trim().strip_prefix("213 ").unwrap().parse().unwrap();
    assert!(held > 0 && held <= 100_000, "{held}");

    // Another camera can neither see, read, delete nor resume it.
    let mut other = ftp_login(&ftp_port, "assignment-b").await;
    let mut listing = String::new();
    let mut data = ftp_store(&mut other, "NLST").await;
    data.read_to_string(&mut listing).await.unwrap();
    assert_eq!(listing, "");
    assert!(ftp_command(&mut other, "").await.starts_with("226"));
    for command in ["SIZE", "DELE"] {
        let reply = ftp_command(
            &mut other,
            &format!("{command} /DCIM/100CANON/IMG_0001.JPG"),
        )
        .await;
        assert!(reply.starts_with("550"), "{command}: {reply}");
    }
    let resume = format!("REST {held}");
    assert!(ftp_command(&mut other, &resume).await.starts_with("350"));
    let data = ftp_store(&mut other, "STOR IMG_0001.JPG").await;
    assert!(ftp_command(&mut other, "").await.starts_with("550"));
    drop(data);
    // The refused offset must not shift the full transfer that follows it.
    let mut data = ftp_store(&mut other, "STOR IMG_0001.JPG").await;
    data.write_all(b"sent again in full").await.unwrap();
    drop(data);
    assert!(ftp_command(&mut other, "").await.starts_with("226"));

    // An offset beyond the partial would leave a gap; the true one resumes it.
    let beyond = format!("REST {}", held + 1);
    assert!(ftp_command(&mut camera, &beyond).await.starts_with("350"));
    let data = ftp_store(&mut camera, "STOR IMG_0001.JPG").await;
    assert!(ftp_command(&mut camera, "").await.starts_with("550"));
    drop(data);
    assert!(ftp_command(&mut camera, &resume).await.starts_with("350"));
    let mut data = ftp_store(&mut camera, "STOR IMG_0001.JPG").await;
    data.write_all(&picture[held..]).await.unwrap();
    drop(data);
    assert!(ftp_command(&mut camera, "").await.starts_with("226"));

    let expected = [
        ("assignment-a", "IMG_0001.JPG", picture),
        ("assignment-a", "IMG_0002.JPG", b"in a folder".to_vec()),
        (
            "assignment-b",
            "IMG_0001.JPG",
            b"sent again in full".to_vec(),
        ),
    ]
    .map(|(assignment, name, bytes)| (assignment.to_owned(), name.to_owned(), bytes));
    assert!(accepted_pictures(&spool) == expected);

    // A clean goodbye and a dropped connection both remove the session's directory.
    assert_eq!(std::fs::read_dir(&ingress).unwrap().count(), 2);
    assert!(ftp_command(&mut camera, "QUIT").await.starts_with("221"));
    drop((camera, other));
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::read_dir(&ingress).unwrap().count() > 0 {
        assert!(
            Instant::now() < deadline,
            "session directory was left behind"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    server.stop().await;
}
