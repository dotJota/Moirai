//! Run with cargo run --manifest-path moirai-network-node/Cargo.toml --example benchmark.
// Select commit_set_benchmark.rs here to use the Vec log instead of B-tree log.
mod control;
mod measurement;
#[path = "commit_btree_set_benchmark.rs"]
mod replica;
mod workload;

fn main() -> std::io::Result<()> {
    replica::main()
}
