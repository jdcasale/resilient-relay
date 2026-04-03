# In-Flight Message Handling for Exactly-Once Delivery

## Problem Statement

When a leader is partitioned while delivering a message to a sink:

```
1. Leader (node 1) has message M in pending state
2. Leader sends M to sink
3. PARTITION HAPPENS
4. Sink processes M successfully, returns OK to node 1
5. Node 1 tries to ack via RAFT - FAILS (can't reach majority)
6. Nodes 2+3 elect new leader (node 2)
7. New leader sees M is still "pending"
```

**The new leader doesn't know if M was delivered to the sink or not.**

- Re-sending M → potential **duplicate delivery** (violates exactly-once)
- Not re-sending → potential **message loss** (if sink delivery actually failed)

## Solution: In-Flight and In-Doubt States

### Message States

```
┌─────────┐     mark_in_flight      ┌───────────┐
│ Pending │ ───────────────────────→│ InFlight  │
└─────────┘                         └───────────┘
                                          │
                    ┌─────────────────────┼─────────────────────┐
                    │                     │                     │
                    ▼                     ▼                     ▼
              (sink success)      (leader partitioned)    (sink failure)
                    │                     │                     │
                    ▼                     ▼                     ▼
              ┌─────────┐          ┌───────────┐          ┌─────────┐
              │  Acked  │          │  InDoubt  │          │ Failed  │
              └─────────┘          └───────────┘          └─────────┘
                                          │
                    ┌─────────────────────┼─────────────────────┐
                    │                     │                     │
                    ▼                     ▼                     ▼
            (old leader rejoins,  (old leader rejoins,   (timeout expires)
             reports success)      reports failure)            │
                    │                     │                     │
                    ▼                     ▼                     ▼
              ┌─────────┐          ┌─────────┐          ┌─────────────────┐
              │  Acked  │          │ Failed  │          │ Failed          │
              └─────────┘          └─────────┘          │ (ambiguous)     │
                                                        └─────────────────┘
```

### State Definitions

1. **Pending**: Message is in queue, not yet being processed by any leader.

2. **InFlight**: A leader has claimed this message and is actively delivering it.
   - Tracks: `leader_id`, `started_at`, `leader_term`
   - Only the claiming leader should be sending this to sink

3. **InDoubt**: Previous leader was delivering this message but got partitioned.
   - Tracks: `previous_leader_id`, `previous_term`, `doubt_started_at`
   - New leader must wait for old leader to report outcome or timeout

4. **Acked**: Message successfully delivered and acknowledged.

5. **Failed**: Message delivery failed (explicit failure or ambiguous timeout).
   - Tracks: `error`, `is_ambiguous`

## RAFT Commands

### New Commands

```rust
enum Command {
    // Existing
    Enqueue { message: SerializableRelayMessage },
    Ack { sequence_id: u64 },
    Nack { sequence_id: u64, error: String },

    // New
    MarkInFlight {
        sequence_id: u64,
        leader_id: NodeId,
        leader_term: u64,
    },

    MarkInDoubt {
        sequence_id: u64,
        previous_leader: NodeId,
        previous_term: u64,
    },

    ForwardedAck {
        sequence_id: u64,
        original_leader: NodeId,
        original_term: u64,
    },

    ForwardedNack {
        sequence_id: u64,
        original_leader: NodeId,
        original_term: u64,
        error: String,
    },

    AmbiguousTimeout {
        sequence_id: u64,
    },
}
```

## Delivery Flow

### Normal Delivery (No Partition)

```rust
async fn deliver_next_message(&self) -> Result<()> {
    // 1. Get next pending message
    let msg = self.get_next_pending()?;

    // 2. Mark as InFlight via RAFT (must succeed before proceeding)
    self.raft.client_write(Command::MarkInFlight {
        sequence_id: msg.sequence_id,
        leader_id: self.node_id,
        leader_term: self.current_term(),
    }).await?;

    // 3. Store locally that we're delivering this (survives partition)
    self.local_in_flight.insert(msg.sequence_id, InFlightRecord {
        term: self.current_term(),
        outcome: None,
    });

    // 4. Send to sink
    let result = self.sink.send(&msg.message).await;

    // 5. Record outcome locally (in case we get partitioned)
    self.local_in_flight.get_mut(&msg.sequence_id).unwrap().outcome = Some(result.clone());

    // 6. Commit ack/nack via RAFT
    match result {
        Ok(_) => {
            self.raft.client_write(Command::Ack {
                sequence_id: msg.sequence_id
            }).await?;
            self.local_in_flight.remove(&msg.sequence_id);
        }
        Err(e) => {
            self.raft.client_write(Command::Nack {
                sequence_id: msg.sequence_id,
                error: e.to_string(),
            }).await?;
            self.local_in_flight.remove(&msg.sequence_id);
        }
    }

    Ok(())
}
```

### New Leader Takeover

When a node becomes leader, it must handle InFlight messages from previous leaders:

```rust
async fn on_become_leader(&self) {
    let queue = self.queue_state.read();

    for msg in queue.messages_in_state(MessageState::InFlight) {
        if msg.in_flight_leader_id != self.node_id {
            // Previous leader was delivering this - mark as InDoubt
            self.raft.client_write(Command::MarkInDoubt {
                sequence_id: msg.sequence_id,
                previous_leader: msg.in_flight_leader_id,
                previous_term: msg.in_flight_term,
            }).await?;

            // Start timeout timer
            self.start_in_doubt_timer(msg.sequence_id, IN_DOUBT_TIMEOUT);
        }
    }
}
```

### Old Leader Rejoins Cluster

When a partitioned leader rejoins:

```rust
async fn on_lost_leadership(&self) {
    // We're no longer leader - check if we have pending outcomes to forward
    for (sequence_id, record) in &self.local_in_flight {
        if let Some(outcome) = &record.outcome {
            // We completed delivery but couldn't commit - forward to new leader
            match outcome {
                Ok(_) => {
                    self.forward_to_leader(Command::ForwardedAck {
                        sequence_id: *sequence_id,
                        original_leader: self.node_id,
                        original_term: record.term,
                    }).await;
                }
                Err(e) => {
                    self.forward_to_leader(Command::ForwardedNack {
                        sequence_id: *sequence_id,
                        original_leader: self.node_id,
                        original_term: record.term,
                        error: e.clone(),
                    }).await;
                }
            }
        }
    }

    self.local_in_flight.clear();
}
```

### InDoubt Timeout

```rust
async fn handle_in_doubt_timeout(&self, sequence_id: u64) {
    // Verify message is still InDoubt (old leader may have reported)
    let msg = self.queue_state.read().get(sequence_id);
    if matches!(msg.state, MessageState::InDoubt { .. }) {
        // Timeout expired - old leader didn't report outcome
        // Dead-letter with ambiguous failure
        self.raft.client_write(Command::AmbiguousTimeout {
            sequence_id,
        }).await?;
    }
}
```

## State Machine Application

```rust
fn apply(&mut self, cmd: Command) -> Response {
    match cmd {
        Command::MarkInFlight { sequence_id, leader_id, leader_term } => {
            let msg = self.queue.get_mut(sequence_id)?;
            if !matches!(msg.state, MessageState::Pending) {
                return Response::Error("message not pending");
            }
            msg.state = MessageState::InFlight {
                leader_id,
                leader_term,
                started_at: now(),
            };
            Response::Ok
        }

        Command::MarkInDoubt { sequence_id, previous_leader, previous_term } => {
            let msg = self.queue.get_mut(sequence_id)?;
            if let MessageState::InFlight { leader_id, leader_term, .. } = msg.state {
                if leader_id == previous_leader && leader_term == previous_term {
                    msg.state = MessageState::InDoubt {
                        previous_leader,
                        previous_term,
                        doubt_started_at: now(),
                    };
                    return Response::Ok;
                }
            }
            Response::Error("invalid state transition")
        }

        Command::ForwardedAck { sequence_id, original_leader, original_term } => {
            let msg = self.queue.get_mut(sequence_id)?;
            // Accept if InDoubt from the same leader/term, or still InFlight from same
            match msg.state {
                MessageState::InDoubt { previous_leader, previous_term, .. }
                | MessageState::InFlight { leader_id: previous_leader, leader_term: previous_term, .. }
                    if previous_leader == original_leader && previous_term == original_term =>
                {
                    self.queue.remove(sequence_id);
                    return Response::Acked(sequence_id);
                }
                _ => Response::Error("stale forwarded ack")
            }
        }

        Command::ForwardedNack { sequence_id, original_leader, original_term, error } => {
            let msg = self.queue.get_mut(sequence_id)?;
            match msg.state {
                MessageState::InDoubt { previous_leader, previous_term, .. }
                | MessageState::InFlight { leader_id: previous_leader, leader_term: previous_term, .. }
                    if previous_leader == original_leader && previous_term == original_term =>
                {
                    self.dead_letter.push(DeadLetter {
                        message: msg.message.clone(),
                        error,
                        is_ambiguous: false,
                    });
                    self.queue.remove(sequence_id);
                    return Response::Failed(sequence_id);
                }
                _ => Response::Error("stale forwarded nack")
            }
        }

        Command::AmbiguousTimeout { sequence_id } => {
            let msg = self.queue.get_mut(sequence_id)?;
            if let MessageState::InDoubt { .. } = msg.state {
                self.dead_letter.push(DeadLetter {
                    message: msg.message.clone(),
                    error: "ambiguous delivery - leader partitioned during delivery".into(),
                    is_ambiguous: true,
                });
                self.queue.remove(sequence_id);
                return Response::Failed(sequence_id);
            }
            Response::Error("not in doubt")
        }

        // ... existing Enqueue, Ack, Nack handlers
    }
}
```

## Configuration

```rust
struct ExactlyOnceConfig {
    /// How long to wait for a partitioned leader to rejoin and report outcome.
    /// Should be longer than typical partition healing time.
    /// Default: 30 seconds
    in_doubt_timeout: Duration,

    /// Maximum time a message can be InFlight before considered stuck.
    /// Protects against leader crashing after MarkInFlight but before sending.
    /// Default: 60 seconds
    in_flight_timeout: Duration,
}
```

## Edge Cases

### 1. Leader crashes before MarkInFlight commits
- Message stays Pending
- New leader processes normally
- **Safe**: No duplicate, no loss

### 2. Leader crashes after MarkInFlight but before sending to sink
- Message is InFlight
- New leader marks InDoubt, waits for timeout
- Timeout expires, message dead-lettered as ambiguous
- **Safe**: No duplicate (never sent to sink), explicit failure recorded

### 3. Multiple rapid leader changes
- Each new leader respects existing InDoubt state
- Timer continues from original doubt_started_at
- **Safe**: Eventually resolves via timeout or original leader rejoining

### 4. Old leader sends stale ForwardedAck
- Term check rejects the stale update
- **Safe**: Stale info ignored

### 5. Old leader rejoins after timeout already expired
- ForwardedAck arrives for already-dead-lettered message
- Check fails (message no longer InDoubt)
- **Safe**: Duplicate ack ignored, message already properly handled

### 6. Sink is idempotent (can handle duplicates)
- If sink has its own deduplication, InDoubt timeout can be shorter
- Or system can be configured to re-deliver instead of dead-letter
- **Configurable**: Trade-off between latency and safety

## Local State Persistence

The `local_in_flight` map must survive process restart (within reason):

```rust
struct InFlightRecord {
    sequence_id: u64,
    term: u64,
    outcome: Option<Result<(), String>>,
    timestamp: Timestamp,
}
```

Options:
1. **Write-ahead log**: Persist to disk before sending to sink
2. **Best-effort**: Keep in memory, accept some ambiguous failures on crash
3. **Hybrid**: Persist only the outcome, reconstruct InFlight set from RAFT state

For simulation testing, in-memory is sufficient.

## Testing Strategy

### Test 1: Normal delivery (no partition)
- Verify message goes Pending → InFlight → Acked
- Verify no ambiguous failures

### Test 2: Partition after MarkInFlight, before sink send
- Partition leader immediately after MarkInFlight
- New leader should mark InDoubt
- Timeout should dead-letter as ambiguous
- Verify no duplicate delivery to sink

### Test 3: Partition after sink success, before Ack
- Let leader send to sink successfully
- Partition before Ack can commit
- New leader marks InDoubt
- Old leader rejoins, forwards ack
- Verify message properly acked, no duplicate

### Test 4: Partition after sink success, old leader never rejoins
- Same as Test 3, but don't heal partition
- Timeout expires
- Verify message dead-lettered as ambiguous
- Verify sink received exactly once

### Test 5: Partition after sink failure
- Leader sends to sink, sink returns error
- Partition before Nack can commit
- Old leader rejoins, forwards nack
- Verify message properly failed (not ambiguous)

### Test 6: Rapid leader changes during InDoubt
- Create partition, new leader marks InDoubt
- Create another partition, third leader takes over
- Verify InDoubt state preserved
- Verify timeout eventually fires

## Implementation Order

1. Add MessageState enum with InFlight and InDoubt variants
2. Add new RAFT commands
3. Implement state machine transitions
4. Add local_in_flight tracking to leader
5. Implement on_become_leader handler
6. Implement on_lost_leadership handler (forwarding)
7. Implement InDoubt timeout handling
8. Add configuration options
9. Write simulation tests
