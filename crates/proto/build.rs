fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_files = &["src/relay.proto", "src/raft.proto"];

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        // Only derive serde for RAFT messages (which only contain bytes)
        .type_attribute(
            "resilient_relay.raft.VoteRequest",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            "resilient_relay.raft.VoteResponse",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            "resilient_relay.raft.AppendEntriesRequest",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            "resilient_relay.raft.AppendEntriesResponse",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            "resilient_relay.raft.InstallSnapshotRequest",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            "resilient_relay.raft.InstallSnapshotResponse",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .compile_protos(proto_files, &["src/"])?;

    // Rerun if protos change
    for proto in proto_files {
        println!("cargo:rerun-if-changed={}", proto);
    }

    Ok(())
}
