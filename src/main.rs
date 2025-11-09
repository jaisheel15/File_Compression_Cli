use tokio::fs::File;
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};
use tokio::task;
use zstd::stream::{Encoder, Decoder};
use tokio::io::{BufReader, BufWriter};
use tokio::sync::mpsc;
use std::io:: Write;
use clap::{Parser , Subcommand};
use indicatif::{ProgressBar, ProgressStyle};

pub async fn compress_file(input_path: &str, output_path: Option<&str>) -> io::Result<()> {
    // --- File setup ---
    let total_size = tokio::fs::metadata(input_path).await?.len();
    let output_path = output_path
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("{input_path}.zst"));

    let input_file = File::open(input_path).await?;
    let output_file = File::create(&output_path).await?;

    // --- Progress bar setup ---
    let bar = ProgressBar::new(total_size);
    bar.set_style(
        ProgressStyle::with_template(
            "[{elapsed_precise}] [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({eta})",
        )
        .unwrap()
        .progress_chars("=>-"),
    );

    // --- Channels for pipeline ---
    // raw chunks from reader -> compressor
    let (tx_raw, mut rx_raw) = mpsc::channel::<Vec<u8>>(8);
    // compressed chunks from compressor -> writer
    let (tx_comp, mut rx_comp) = mpsc::channel::<Vec<u8>>(8);

    // ================================
    // 1️⃣ Reader Task
    // ================================
    let reader_bar = bar.clone();
    let reader_handle = tokio::spawn(async move {
        let mut reader = BufReader::new(input_file);
        let mut buf = vec![0u8; 65536];

        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            reader_bar.inc(n as u64);
            // Send a copy of the read chunk to compressor
            if tx_raw.send(buf[..n].to_vec()).await.is_err() {
                break; // compressor dropped
            }
        }
        drop(tx_raw);
        Ok::<_, io::Error>(())
    });

    // ================================
    // 2️⃣ Compressor Task
    // ================================
    let compressor_handle = task::spawn_blocking(move || {
        // Create a writer that sends compressed chunks through the channel
        struct ChannelWriter {
            tx: mpsc::Sender<Vec<u8>>,
        }
        
        impl std::io::Write for ChannelWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.tx.blocking_send(buf.to_vec())
                    .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "channel closed"))?;
                Ok(buf.len())
            }
            
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        
        let channel_writer = ChannelWriter { tx: tx_comp.clone() };
        let mut encoder = Encoder::new(channel_writer, 10).unwrap();
        
        // Process all chunks through the encoder - compressed data streams out automatically
        while let Some(chunk) = rx_raw.blocking_recv() {
            encoder.write_all(&chunk).unwrap();
        }
        
        // Finish compression and flush any remaining data
        encoder.finish().unwrap();
        drop(tx_comp);
        Ok::<_, io::Error>(())
    });

    // ================================
    // 3️⃣ Writer Task
    // ================================
    let writer_handle = tokio::spawn(async move {
        let mut writer = BufWriter::new(output_file);
        while let Some(comp_chunk) = rx_comp.recv().await {
            writer.write_all(&comp_chunk).await?;
        }
        writer.flush().await?;
        Ok::<_, io::Error>(())
    });

    // --- Wait for all tasks to finish ---
    let _ = tokio::try_join!(reader_handle, compressor_handle, writer_handle)?;

    bar.finish_with_message("Compression complete ✅");
    
    // Get compressed file size and calculate compression ratio
    let compressed_size = tokio::fs::metadata(&output_path).await?.len();
    let compression_ratio = (compressed_size as f64 / total_size as f64) * 100.0;
    let space_saved = total_size - compressed_size;
    let space_saved_percent = 100.0 - compression_ratio;
    
    println!("\n📦 Compression Summary:");
    println!("   Original size:   {} bytes ({:.2} MB)", total_size, total_size as f64 / 1_048_576.0);
    println!("   Compressed size: {} bytes ({:.2} MB)", compressed_size, compressed_size as f64 / 1_048_576.0);
    println!("   Space saved:     {} bytes ({:.2} MB)", space_saved, space_saved as f64 / 1_048_576.0);
    println!("   Compression ratio: {:.2}% of original", compression_ratio);
    println!("   Space saved: {:.2}%", space_saved_percent);
    println!("   Output: {}", output_path);

    Ok(())
}

/// Streamed, async decompression pipeline
pub async fn decompress_file(input_path: &str, output_path: Option<&str>) -> io::Result<()> {
    // --- Metadata & output setup ---
    let compressed_size = tokio::fs::metadata(input_path).await?.len();
    let output_path = output_path
        .map(|s| s.to_string())
        .unwrap_or_else(|| input_path.trim_end_matches(".zst").to_string());

    let output_file = File::create(&output_path).await?;

    // --- Progress bar ---
    let bar = ProgressBar::new(compressed_size);
    bar.set_style(
        ProgressStyle::with_template(
            "[{elapsed_precise}] [{bar:40.green/blue}] {bytes}/{total_bytes} ({eta})",
        )
        .unwrap()
        .progress_chars("=>-"),
    );

    // --- Channels for pipeline ---
    // compressed chunks from reader -> decompressor
    let (tx_comp, mut rx_comp) = mpsc::channel::<Vec<u8>>(8);
    // decompressed chunks from decompressor -> writer
    let (tx_decomp, mut rx_decomp) = mpsc::channel::<Vec<u8>>(8);

    // ================================
    // 1️⃣ Reader Task
    // ================================
    let reader_bar = bar.clone();
    let reader_path = input_path.to_string();
    let reader_handle = tokio::spawn(async move {
        let mut reader = BufReader::new(File::open(reader_path).await?);
        let mut buf = vec![0u8; 65536];

        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            reader_bar.inc(n as u64);
            if tx_comp.send(buf[..n].to_vec()).await.is_err() {
                break; // decompressor dropped
            }
        }
        drop(tx_comp);
        Ok::<_, io::Error>(())
    });

    // ================================
    // 2️⃣ Decompressor Task
    // ================================
    let decompressor_handle = tokio::spawn(async move {
        while let Some(chunk) = rx_comp.recv().await {
            // Run decompression in blocking thread
            let decompressed_chunk = task::spawn_blocking(move || {
                let mut decoder = Decoder::new(&chunk[..]).unwrap();
                let mut output = Vec::new();
                std::io::copy(&mut decoder, &mut output).unwrap();
                output
            })
            .await
            .unwrap();

            if tx_decomp.send(decompressed_chunk).await.is_err() {
                break; // writer dropped
            }
        }
        drop(tx_decomp);
        Ok::<_, io::Error>(())
    });

    // ================================
    // 3️⃣ Writer Task
    // ================================
    let writer_handle = tokio::spawn(async move {
        let mut writer = BufWriter::new(output_file);
        while let Some(chunk) = rx_decomp.recv().await {
            writer.write_all(&chunk).await?;
        }
        writer.flush().await?;
        Ok::<_, io::Error>(())
    });

    // --- Wait for all tasks to finish ---
    let _ = tokio::try_join!(reader_handle, decompressor_handle, writer_handle)?;

    bar.finish_with_message("Decompression complete ✅");
    println!("Decompressed -> {}", output_path);

    Ok(())
}


#[derive(Parser, Debug)]
#[command(name = "rust-compress", about = "A simple async file compressor using zstd", version = "1.0")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}


#[derive(Subcommand,Debug)]
enum Commands {
    Compress{
        #[arg(short,long)]
        input:String,
        #[arg(short,long)]
        output:Option<String>
    },
    Decompress{
        #[arg(short, long)]
        input:String,
        #[arg(short,long)]
        output:Option<String>
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Cli::parse();

match &args.command {
    Commands::Compress { input, output } => {
        println!("Compressing {input}");
        compress_file(input, output.as_deref()).await?;
    }
    Commands::Decompress { input, output } => {
        println!("DeCompressing {input}");
        decompress_file(input, output.as_deref()).await?;
    }
}
Ok(())
    }

