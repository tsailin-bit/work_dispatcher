# WorkDispatcher

一个简单而强大的、基于 Actor 模型的 Rust 并发数据处理**分发**框架。

`WorkDispatcher` 提供了一种通用的、符合人体工程学的方式来构建一个处理系统。它从一个数据源（`Producer`）读取数据项，并将它们**分发**到一个异步工作者（`Processor`）池中进行并发处理。该框架抽象了通道、任务生成和优雅关闭的复杂性，让您能专注于核心业务逻辑。

## 特性

- **生产者-消费者模型**: 将数据生成与数据处理解耦。
- **并发处理**: 利用异步 Actor 池并行处理数据项，最大化吞吐量。
- **背压处理**: 使用有界通道，防止因生产者速度快于消费者而导致的内存溢出问题。
- **类型安全与泛型**: 使用 trait 来定义您自己的数据项、生产者和处理器。
- **简洁的 API**: 使用流式构建器风格的 API，轻松设置和运行复杂的处理系统。
- **基于 Tokio & Flume**: 依赖业界标准的 crate，提供高性能的异步运行时和通道。

## 快速上手

将 `work_dispatcher` 添加到您的 `Cargo.toml` 文件中：

```toml
[dependencies]
work_dispatcher = "0.1.0" 
tokio = { version = "1", features = ["full"] }
anyhow = "1.0"
async-trait = "0.1"
flume = "0.11"
```
然后，只需几步即可创建您的分发器：
```rust
use anyhow::Result;
use async_trait::async_trait;
use flume::Sender;
use std::time::Duration;
use work_dispatcher::{Producer, Processor, WorkDispatcher};

// 1. 定义你的数据结构
#[derive(Debug)]
struct DataItem {
    id: i32,
}

// 2. 为你的数据源实现 Producer trait
struct MyProducer;

impl Producer for MyProducer {
    type Item = DataItem;

    fn run(self, sender: Sender<Self::Item>) {
        println!("[生产者] 开始生成数据...");
        for i in 0..100 {
            // Producer 在阻塞线程中运行，使用 `send_blocking`
            sender.send_blocking(DataItem { id: i })?;
        }
        println!("[生产者] 数据生成完毕。");
        Ok(())
    }
}

// 3. 为你的处理逻辑实现 Processor trait
#[derive(Clone)]
struct MyProcessor;

#[async_trait]
impl Processor for MyProcessor {
    type Item = DataItem;
    type Context = String; // 所有工作者共享的上下文

    async fn process(&self, item: Self::Item, context: &Self::Context) {
        println!(
            "[处理器] 正在处理项目 #{}，上下文: '{}'",
            item.id, context
        );
        // 模拟异步工作，如数据库调用或 API 请求
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(())
    }
}

// 4. 构建并运行 WorkDispatcher
#[tokio::main]
async fn main() -> Result<()> {
    let producer = MyProducer;
    let processor = MyProcessor;
    let context = "共享的数据库连接池".to_string();

    WorkDispatcher::new(producer, processor, context)
        .workers(8)      // 使用 8 个并发工作者
        .buffer(500)     // 设置通道缓冲区大小为 500
        .run()
        .await?;

    println!("分发器成功执行完毕！");
    Ok(())
}
```
##  许可证
本项目采用 MIT 许可：[MIT license](https://opensource.org/license/MIT)

## 贡献
欢迎任何形式的贡献！请随时提交 Pull Request 或开启 Issue。