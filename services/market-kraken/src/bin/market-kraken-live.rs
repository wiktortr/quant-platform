fn main() -> anyhow::Result<()> {
    market_kraken::live::serve(market_kraken::Config::load()?)
}
