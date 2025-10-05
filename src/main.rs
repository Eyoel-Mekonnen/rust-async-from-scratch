use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

enum SimpleFuture {
    Ready(String),
    Pending,
}

pub trait SimplePoll {
    fn poll(&mut self, taskId: usize, waker: SimpleWaker) -> SimpleFuture;
}

type TaskId = usize;

struct SimpleWaker {
    task_sender: Sender<TaskId>,
    task_id: TaskId,
}

impl SimpleWaker {
    fn wake(self) {
        self.task_sender.send(self.task_id);
    }
}

struct SimpleExecutor {
    tasks: HashMap<TaskId, Box<dyn SimplePoll>>,
    wake_sender: Sender<TaskId>,
    wake_reciever: Receiver<TaskId>,
    next_task_id: TaskId,
}

impl SimpleExecutor {
    fn new() -> Self {
        let (wake_sender, wake_reciever) = mpsc::channel();
        Self {
            tasks: HashMap::new(),
            wake_sender: wake_sender,
            wake_reciever: wake_reciever,
            next_task_id: 1,
        }
    }

    fn spawn(&mut self, task: Box<dyn SimplePoll>) {
        //insertion of task right
        let task_id = self.next_task_id;
        self.next_task_id += 1;
        self.tasks.insert(task_id, task);
        println!("Inserted Task ID : {}", task_id);
        self.wake_sender.send(task_id);
    }

    fn run(&mut self) {
        while !self.tasks.is_empty() {
            println!("Running Executor");
            if let Ok(task_id) = self.wake_reciever.recv() {
                if let Some(mut task) = self.tasks.remove(&task_id) {
                    //i have the task for that exact task_id from the hashmap
                    let waker = SimpleWaker {
                        task_sender: self.wake_sender.clone(),
                        task_id: task_id,
                    };
                    //println!("Created Waker for task: {}", task_id);

                    match task.poll(task_id, waker) {
                        SimpleFuture::Ready(result) => {
                            println!("Future is Ready with result: {}", result);
                        }
                        SimpleFuture::Pending => {
                            println!("Future is Pending Task ID: {}", task_id);
                            self.tasks.insert(task_id, task);
                        }
                    }
                } else {
                    println!("Task ID: {} does not exist", task_id);
                }
            } else {
                println!("Executor Did not recieve any Task id");
            }
        }
    }
}

struct FileDownloadDisk {
    url: String,
    progress: Arc<Mutex<Option<u32>>>,
    finished_progress: u32,
    started: bool,
}

impl FileDownloadDisk {
    fn new(url: &str, finish_progess: u32) -> Self {
        Self {
            url: url.to_string(),
            progress: Arc::new(Mutex::new(Some(0))),
            finished_progress: finish_progess,
            started: false,
        }
    }
}

impl SimplePoll for FileDownloadDisk {
    fn poll(&mut self, task_id: usize, waker: SimpleWaker) -> SimpleFuture {
        let progress = self.progress.lock().unwrap().unwrap();
        if progress >= self.finished_progress {
            let result = format!("Finished Result: {}", self.url);
            println!("I am ready");
            return SimpleFuture::Ready(result);
        } else if self.started == false {
            let progress_clone = Arc::clone(&self.progress);
            thread::spawn(move || {
                let mut progress_new = 0;
                for _ in 1..=10 {
                    println!(
                        "File Downloaidng Progress TaskID: {}|:| [{}../100]",
                        task_id,
                        10 + progress_new
                    );
                    thread::sleep(Duration::from_secs(task_id as u64));
                    progress_new = progress_new + 10;
                }
                if progress_new == 100 {
                    *progress_clone.lock().unwrap() = Some(100);
                }
                waker.wake();
            });
        }
        SimpleFuture::Pending
    }
}

fn main() {
    let mut executor = SimpleExecutor::new();

    executor.spawn(Box::new(FileDownloadDisk::new("http://example.com", 100)));
    executor.spawn(Box::new(FileDownloadDisk::new("http://example2.com", 100)));
    executor.run();
}
