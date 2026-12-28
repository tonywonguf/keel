# membership Specification

## Purpose

How members come, go and get replaced without a risk for confirmed writes.

## Requirements

### Requirement: A raft id is used one time
A cluster SHALL refuse a new member with an id that was used before. A removal SHALL be final.

#### Scenario: Id of a removed member
- **WHEN** a client adds a member with the id of a removed one
- **THEN** all members refuse the change in the same way

#### Scenario: Scale down and up in Kubernetes
- **WHEN** a cluster goes from 5 members to 3 and back to 5
- **THEN** the pods get their old names and addresses, and new raft ids

### Requirement: A new member has no vote until it has caught up
The operator SHALL add a member as a learner. It SHALL give the member its vote only when the member is ready and has almost the complete log.

#### Scenario: Pod that never starts
- **WHEN** a new pod cannot start
- **THEN** the majority of the old members does not change, and the operator can take the member back

### Requirement: Messages reach only the member that they name
A member SHALL refuse a connection that is for another id or that comes from a removed member.

#### Scenario: Old process at the address of a new member
- **WHEN** a message for the new member reaches a process with the old id
- **THEN** the process refuses the connection and takes no message

### Requirement: One disruptive step at a time
The operator SHALL take no step while there is no majority, or while a member that is not the target of the step is down or behind.

#### Scenario: Member removed by hand
- **WHEN** a pod other than the last one is not a member any more
- **THEN** the operator reports the state as degraded and does nothing
