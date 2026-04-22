//! gRPC server for handling RAFT RPCs.
//!
//! This module provides the server-side implementation of the RAFT RPC service.

use resilient_relay_types::metrics::{record_raft_rpc, values};
use crate::raft::types::{
    AppendEntriesRequest, BatchItemResult, Command, InstallSnapshotRequest, Node, NodeId, Raft,
    Response, SerializableRelayMessage, VoteRequest,
};
use resilient_relay_proto::raft::raft_service_server::{
    RaftService as RaftServiceTrait, RaftServiceServer,
};
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response as TonicResponse, Status};

/// gRPC server for RAFT RPCs.
pub struct RaftServer {
    raft: Arc<Raft>,
    node_id: NodeId,
}

impl RaftServer {
    /// Create a new RAFT server.
    pub fn new(raft: Arc<Raft>, node_id: NodeId) -> Self {
        Self { raft, node_id }
    }

    /// Create a tonic service from this server.
    pub fn into_service(self) -> RaftServiceServer<Self> {
        RaftServiceServer::new(self)
    }
}

#[tonic::async_trait]
impl RaftServiceTrait for RaftServer {
    async fn vote(
        &self,
        request: Request<resilient_relay_proto::raft::VoteRequest>,
    ) -> Result<TonicResponse<resilient_relay_proto::raft::VoteResponse>, Status> {
        let start = Instant::now();
        let payload = request.into_inner().payload;

        let vote_req: VoteRequest = bincode::deserialize(&payload)
            .map_err(|e| Status::invalid_argument(format!("failed to deserialize: {}", e)))?;

        // Extract candidate ID for metrics before the call
        let candidate_id = vote_req.vote.leader_id.node_id;

        let result = self
            .raft
            .vote(vote_req)
            .await
            .map_err(|e| {
                record_raft_rpc(values::VOTE, candidate_id, start.elapsed().as_secs_f64(), false);
                Status::internal(format!("raft error: {}", e))
            })?;

        let resp_payload = bincode::serialize(&result)
            .map_err(|e| Status::internal(format!("failed to serialize: {}", e)))?;

        record_raft_rpc(values::VOTE, candidate_id, start.elapsed().as_secs_f64(), true);

        Ok(TonicResponse::new(resilient_relay_proto::raft::VoteResponse {
            payload: resp_payload,
        }))
    }

    async fn append_entries(
        &self,
        request: Request<resilient_relay_proto::raft::AppendEntriesRequest>,
    ) -> Result<TonicResponse<resilient_relay_proto::raft::AppendEntriesResponse>, Status> {
        let start = Instant::now();
        let payload = request.into_inner().payload;

        let append_req: AppendEntriesRequest = bincode::deserialize(&payload)
            .map_err(|e| Status::invalid_argument(format!("failed to deserialize: {}", e)))?;

        // Extract leader ID for metrics before the call
        let leader_id = append_req.vote.leader_id.node_id;

        let result = self
            .raft
            .append_entries(append_req)
            .await
            .map_err(|e| {
                record_raft_rpc(values::APPEND_ENTRIES, leader_id, start.elapsed().as_secs_f64(), false);
                Status::internal(format!("raft error: {}", e))
            })?;

        let resp_payload = bincode::serialize(&result)
            .map_err(|e| Status::internal(format!("failed to serialize: {}", e)))?;

        record_raft_rpc(values::APPEND_ENTRIES, leader_id, start.elapsed().as_secs_f64(), true);

        Ok(TonicResponse::new(
            resilient_relay_proto::raft::AppendEntriesResponse {
                payload: resp_payload,
            },
        ))
    }

    async fn install_snapshot(
        &self,
        request: Request<resilient_relay_proto::raft::InstallSnapshotRequest>,
    ) -> Result<TonicResponse<resilient_relay_proto::raft::InstallSnapshotResponse>, Status> {
        let start = Instant::now();
        let payload = request.into_inner().payload;

        let snapshot_req: InstallSnapshotRequest = bincode::deserialize(&payload)
            .map_err(|e| Status::invalid_argument(format!("failed to deserialize: {}", e)))?;

        // Extract leader ID for metrics before the call
        let leader_id = snapshot_req.vote.leader_id.node_id;

        let result = self
            .raft
            .install_snapshot(snapshot_req)
            .await
            .map_err(|e| {
                record_raft_rpc(values::INSTALL_SNAPSHOT, leader_id, start.elapsed().as_secs_f64(), false);
                Status::internal(format!("raft error: {}", e))
            })?;

        let resp_payload = bincode::serialize(&result)
            .map_err(|e| Status::internal(format!("failed to serialize: {}", e)))?;

        record_raft_rpc(values::INSTALL_SNAPSHOT, leader_id, start.elapsed().as_secs_f64(), true);

        Ok(TonicResponse::new(
            resilient_relay_proto::raft::InstallSnapshotResponse {
                payload: resp_payload,
            },
        ))
    }

    async fn forward_enqueue(
        &self,
        request: Request<resilient_relay_proto::raft::ForwardEnqueueRequest>,
    ) -> Result<TonicResponse<resilient_relay_proto::raft::ForwardEnqueueResponse>, Status> {
        let start = Instant::now();
        let payload = request.into_inner().payload;

        // Deserialize the SerializableRelayMessage (client sends this type)
        let message: SerializableRelayMessage = bincode::deserialize(&payload)
            .map_err(|e| Status::invalid_argument(format!("failed to deserialize: {}", e)))?;

        let cmd = Command::Enqueue { message };

        match self.raft.client_write(cmd).await {
            Ok(result) => {
                let response = result.data;
                let success = matches!(response, Response::Enqueued { .. });
                record_raft_rpc(values::FORWARD_ENQUEUE, 0, start.elapsed().as_secs_f64(), success);

                let proto_response = match response {
                    Response::Enqueued { sequence_id } => {
                        resilient_relay_proto::raft::ForwardEnqueueResponse {
                            success: true,
                            duplicate: false,
                            queue_full: false,
                            sequence_id,
                            error: String::new(),
                        }
                    }
                    Response::Duplicate => resilient_relay_proto::raft::ForwardEnqueueResponse {
                        success: false,
                        duplicate: true,
                        queue_full: false,
                        sequence_id: 0,
                        error: String::new(),
                    },
                    Response::QueueFull => resilient_relay_proto::raft::ForwardEnqueueResponse {
                        success: false,
                        duplicate: false,
                        queue_full: true,
                        sequence_id: 0,
                        error: String::new(),
                    },
                    Response::Error(msg) => resilient_relay_proto::raft::ForwardEnqueueResponse {
                        success: false,
                        duplicate: false,
                        queue_full: false,
                        sequence_id: 0,
                        error: msg,
                    },
                    _ => resilient_relay_proto::raft::ForwardEnqueueResponse {
                        success: false,
                        duplicate: false,
                        queue_full: false,
                        sequence_id: 0,
                        error: "unexpected response".to_string(),
                    },
                };
                Ok(TonicResponse::new(proto_response))
            }
            Err(e) => {
                record_raft_rpc(values::FORWARD_ENQUEUE, 0, start.elapsed().as_secs_f64(), false);
                // Return error as a response, not a gRPC error, so the caller can handle it
                Ok(TonicResponse::new(
                    resilient_relay_proto::raft::ForwardEnqueueResponse {
                        success: false,
                        duplicate: false,
                        queue_full: false,
                        sequence_id: 0,
                        error: format!("raft error: {}", e),
                    },
                ))
            }
        }
    }

    async fn forward_enqueue_batch(
        &self,
        request: Request<resilient_relay_proto::raft::ForwardEnqueueBatchRequest>,
    ) -> Result<TonicResponse<resilient_relay_proto::raft::ForwardEnqueueBatchResponse>, Status> {
        let start = Instant::now();
        let payloads = request.into_inner().payloads;

        // Deserialize all messages
        let messages: Result<Vec<SerializableRelayMessage>, _> = payloads
            .iter()
            .map(|p| bincode::deserialize(p))
            .collect();
        let messages = messages
            .map_err(|e| Status::invalid_argument(format!("failed to deserialize: {}", e)))?;

        // Create batch command
        let cmd = Command::EnqueueBatch { messages };

        match self.raft.client_write(cmd).await {
            Ok(result) => {
                let response = result.data;
                let results = match response {
                    Response::BatchResult { results } => results
                        .into_iter()
                        .map(|r| match r {
                            BatchItemResult::Enqueued { sequence_id } => {
                                resilient_relay_proto::raft::ForwardEnqueueBatchItemResult {
                                    success: true,
                                    duplicate: false,
                                    queue_full: false,
                                    sequence_id,
                                    error: String::new(),
                                }
                            }
                            BatchItemResult::Duplicate => {
                                resilient_relay_proto::raft::ForwardEnqueueBatchItemResult {
                                    success: false,
                                    duplicate: true,
                                    queue_full: false,
                                    sequence_id: 0,
                                    error: String::new(),
                                }
                            }
                            BatchItemResult::QueueFull => {
                                resilient_relay_proto::raft::ForwardEnqueueBatchItemResult {
                                    success: false,
                                    duplicate: false,
                                    queue_full: true,
                                    sequence_id: 0,
                                    error: String::new(),
                                }
                            }
                            BatchItemResult::Error(msg) => {
                                resilient_relay_proto::raft::ForwardEnqueueBatchItemResult {
                                    success: false,
                                    duplicate: false,
                                    queue_full: false,
                                    sequence_id: 0,
                                    error: msg,
                                }
                            }
                        })
                        .collect(),
                    _ => {
                        // Unexpected response type
                        vec![resilient_relay_proto::raft::ForwardEnqueueBatchItemResult {
                            success: false,
                            duplicate: false,
                            queue_full: false,
                            sequence_id: 0,
                            error: "unexpected response type".to_string(),
                        }]
                    }
                };

                record_raft_rpc(
                    values::FORWARD_ENQUEUE,
                    0,
                    start.elapsed().as_secs_f64(),
                    true,
                );

                Ok(TonicResponse::new(
                    resilient_relay_proto::raft::ForwardEnqueueBatchResponse { results },
                ))
            }
            Err(e) => {
                record_raft_rpc(values::FORWARD_ENQUEUE, 0, start.elapsed().as_secs_f64(), false);
                // Return error as a response with a single error item
                Ok(TonicResponse::new(
                    resilient_relay_proto::raft::ForwardEnqueueBatchResponse {
                        results: vec![resilient_relay_proto::raft::ForwardEnqueueBatchItemResult {
                            success: false,
                            duplicate: false,
                            queue_full: false,
                            sequence_id: 0,
                            error: format!("raft error: {}", e),
                        }],
                    },
                ))
            }
        }
    }

    async fn get_status(
        &self,
        _request: Request<resilient_relay_proto::raft::GetStatusRequest>,
    ) -> Result<TonicResponse<resilient_relay_proto::raft::GetStatusResponse>, Status> {
        let metrics = self.raft.metrics().borrow().clone();

        // Check if we have a valid membership configuration
        let voter_ids: Vec<u64> = metrics
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        let has_membership = !voter_ids.is_empty();

        // Check if this node is the leader
        let is_leader = metrics.current_leader == Some(self.node_id);

        Ok(TonicResponse::new(
            resilient_relay_proto::raft::GetStatusResponse {
                node_id: self.node_id,
                current_term: metrics.current_term,
                is_leader,
                has_membership,
                voter_ids,
            },
        ))
    }

    async fn join_cluster(
        &self,
        request: Request<resilient_relay_proto::raft::JoinClusterRequest>,
    ) -> Result<TonicResponse<resilient_relay_proto::raft::JoinClusterResponse>, Status> {
        let req = request.into_inner();
        let new_node_id = req.node_id;
        let new_node_addr = req.rpc_addr;

        tracing::info!(
            "Received join cluster request from node {} at {}",
            new_node_id,
            new_node_addr
        );

        // Check if we're the leader
        let metrics = self.raft.metrics().borrow().clone();
        let is_leader = metrics.current_leader == Some(self.node_id);

        if !is_leader {
            // Not the leader - redirect to leader
            let leader_addr = if let Some(leader_id) = metrics.current_leader {
                // Try to find leader's address from membership
                metrics
                    .membership_config
                    .membership()
                    .get_node(&leader_id)
                    .map(|n| n.rpc_addr.clone())
                    .unwrap_or_default()
            } else {
                String::new()
            };

            return Ok(TonicResponse::new(
                resilient_relay_proto::raft::JoinClusterResponse {
                    success: false,
                    error: "Not the leader".to_string(),
                    is_leader: false,
                    leader_addr,
                },
            ));
        }

        // We're the leader - add the new node as a learner first
        let new_node = Node {
            rpc_addr: new_node_addr.clone(),
        };

        // Add as learner (non-voting member that receives log replication)
        match self.raft.add_learner(new_node_id, new_node.clone(), true).await {
            Ok(_) => {
                tracing::info!("Added node {} as learner", new_node_id);
            }
            Err(e) => {
                let err_msg = format!("Failed to add learner: {}", e);
                tracing::warn!("{}", err_msg);
                return Ok(TonicResponse::new(
                    resilient_relay_proto::raft::JoinClusterResponse {
                        success: false,
                        error: err_msg,
                        is_leader: true,
                        leader_addr: String::new(),
                    },
                ));
            }
        }

        // Now promote to voter by changing membership
        // Remove any existing nodes with the same address (dead incarnations from restarts)
        let membership = metrics.membership_config.membership();
        let current_voter_ids: std::collections::BTreeSet<NodeId> = membership
            .voter_ids()
            .collect();

        let mut new_voter_ids: std::collections::BTreeSet<NodeId> = current_voter_ids
            .iter()
            .filter(|&id| {
                // Keep nodes that have a different address than the joining node
                membership
                    .get_node(id)
                    .map(|n| n.rpc_addr != new_node_addr)
                    .unwrap_or(true) // Keep if we can't find the node (shouldn't happen)
            })
            .cloned()
            .collect();

        // Log if we're removing any dead nodes
        let removed_count = current_voter_ids.len() - new_voter_ids.len();
        if removed_count > 0 {
            tracing::info!(
                "Removing {} dead node(s) with address {} from membership",
                removed_count,
                new_node_addr
            );
        }

        new_voter_ids.insert(new_node_id);

        match self.raft.change_membership(new_voter_ids, false).await {
            Ok(_) => {
                tracing::info!(
                    "Node {} promoted to voter, membership updated",
                    new_node_id
                );
                Ok(TonicResponse::new(
                    resilient_relay_proto::raft::JoinClusterResponse {
                        success: true,
                        error: String::new(),
                        is_leader: true,
                        leader_addr: String::new(),
                    },
                ))
            }
            Err(e) => {
                let err_msg = format!("Failed to promote to voter: {}", e);
                tracing::warn!("{}", err_msg);
                Ok(TonicResponse::new(
                    resilient_relay_proto::raft::JoinClusterResponse {
                        success: false,
                        error: err_msg,
                        is_leader: true,
                        leader_addr: String::new(),
                    },
                ))
            }
        }
    }
}
