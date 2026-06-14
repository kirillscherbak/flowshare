fn main() {
    uniffi::generate_scaffolding("src/flowshare_core.udl").expect("uniffi scaffolding");
}
