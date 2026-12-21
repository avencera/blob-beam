--------------------------- MODULE DownloadResume ---------------------------
EXTENDS Naturals
CONSTANTS Fault, Joined

\* In a join, chunk 1 is a fixed object and chunk 2 can shrink.
Workers == 1..2
Bytes == 1..4
Size(v) == IF Joined THEN (IF v = 3 THEN 3 ELSE 4)
           ELSE (IF v = 3 THEN 4 ELSE 3)
Version(w, v) == IF Joined /\ w = 1 THEN 1 ELSE v
First(w) == 2 * w - 1
Last(w, v) == IF w = 1 THEN 2 ELSE Size(v)
Source(v, i) == 10 * (IF Joined /\ i <= 2 THEN 1 ELSE v) + i
Blank == [i \in Bytes |-> 0]
Empty == [w \in Workers |-> FALSE]
Zero == [w \in Workers |-> 0]

VARIABLES remote, pin, phase, part, disk, saved, flags, syncing, snapshot,
          cursor, stage, reply, dest
vars == <<remote, pin, phase, part, disk, saved, flags, syncing, snapshot,
          cursor, stage, reply, dest>>

Idle == [w \in Workers |-> "open"]
Init ==
    /\ remote = 1 /\ pin = 0 /\ phase = "idle"
    /\ part = Blank /\ disk = Blank /\ saved = 0 /\ flags = Empty
    /\ syncing = FALSE /\ snapshot = Empty
    /\ cursor = Zero /\ stage = Idle /\ reply = Zero /\ dest = Blank

Change ==
    /\ remote = 1 /\ remote' \in {2, 3}
    /\ UNCHANGED <<pin, phase, part, disk, saved, flags, syncing, snapshot,
                   cursor, stage, reply, dest>>
Probe ==
    /\ phase = "idle" /\ phase' = "probed" /\ pin' = remote
    /\ UNCHANGED <<remote, part, disk, saved, flags, syncing, snapshot,
                   cursor, stage, reply, dest>>
Lock ==
    /\ phase = "probed" /\ phase' = "locked"
    /\ UNCHANGED <<remote, pin, part, disk, saved, flags, syncing, snapshot,
                   cursor, stage, reply, dest>>
Resume ==
    LET reuse == saved = pin \/ (Fault = "ignoreResume" /\ saved # 0 /\ Size(saved) = Size(pin))
    IN /\ phase = "locked" /\ phase' = "active"
       /\ part' = IF reuse THEN disk ELSE Blank
       /\ disk' = IF reuse THEN disk ELSE Blank
       /\ flags' = IF reuse THEN flags ELSE Empty
       /\ saved' = pin
       /\ stage' = [w \in Workers |-> IF reuse /\ flags[w] THEN "done" ELSE "open"]
       /\ UNCHANGED <<remote, pin, syncing, snapshot, cursor, reply, dest>>

\* A successful response pins its own body even if the object subsequently changes.
Open(w) ==
    /\ phase = "active" /\ stage[w] = "open"
    /\ \E status \in {"206", "412", "wrongRange"} :
        LET accept == /\ status # "412"
                      /\ (Version(w, remote) = Version(w, pin) \/ Fault = "noPin")
                      /\ Size(Version(w, remote)) = Size(Version(w, pin))
                      /\ (status = "206" \/ Fault = "wrongOffset")
        IN /\ phase' = IF accept THEN "active" ELSE "failed"
           /\ stage' = IF accept THEN [stage EXCEPT ![w] = "body"] ELSE stage
           /\ reply' = IF accept THEN [reply EXCEPT ![w] = IF status = "206" THEN remote ELSE 0]
                       ELSE reply
    /\ UNCHANGED <<remote, pin, part, disk, saved, flags, syncing, snapshot, cursor, dest>>
Receive(w) ==
    /\ phase = "active" /\ stage[w] = "body"
    /\ stage' = [stage EXCEPT ![w] = "pending"]
    /\ cursor' = [cursor EXCEPT ![w] = @ + 1]
    /\ UNCHANGED <<remote, pin, phase, part, disk, saved, flags, syncing,
                   snapshot, reply, dest>>
Position(w) == First(w) + cursor[w] - 1
Land(w) ==
    LET i == Position(w)
    IN /\ phase = "active" /\ stage[w] = "pending"
       /\ part' = [part EXCEPT ![i] = IF reply[w] = 0 THEN Source(pin, 1 + (i % Size(pin)))
                                     ELSE Source(reply[w], i)]
       /\ stage' = [stage EXCEPT ![w] = IF i = Last(w, pin) THEN "trailers" ELSE "body"]
       /\ UNCHANGED <<remote, pin, phase, disk, saved, flags, syncing, snapshot,
                      cursor, reply, dest>>
Drop(w) ==
    /\ phase = "active" /\ stage[w] \in {"body", "trailers"}
    /\ cursor' = [cursor EXCEPT ![w] = IF stage[w] = "trailers" THEN 0 ELSE @]
    /\ stage' = [stage EXCEPT ![w] = "open"]
    /\ UNCHANGED <<remote, pin, phase, part, disk, saved, flags, syncing,
                   snapshot, reply, dest>>
WriteError(w) ==
    LET retry == Fault = "maskError" /\ Position(w) < Last(w, pin)
    IN /\ phase = "active" /\ stage[w] = "pending"
       /\ phase' = IF retry THEN "active" ELSE "failed"
       /\ stage' = [stage EXCEPT ![w] = IF retry THEN "open" ELSE "failed"]
       /\ UNCHANGED <<remote, pin, part, disk, saved, flags, syncing, snapshot,
                      cursor, reply, dest>>
Complete(w) ==
    /\ phase = "active" /\ stage[w] = "trailers"
    /\ stage' = [stage EXCEPT ![w] = "done"]
    /\ UNCHANGED <<remote, pin, phase, part, disk, saved, flags, syncing,
                   snapshot, cursor, reply, dest>>

Finished == [w \in Workers |-> stage[w] = "done"]
Sync ==
    /\ phase \in {"active", "failed"} /\ ~syncing /\ Finished # flags
    /\ syncing' = TRUE /\ snapshot' = Finished
    /\ disk' = IF Fault = "earlyState" THEN disk ELSE part
    /\ UNCHANGED <<remote, pin, phase, part, saved, flags, cursor, stage, reply, dest>>
Publish ==
    /\ syncing /\ syncing' = FALSE /\ flags' = snapshot
    /\ UNCHANGED <<remote, pin, phase, part, disk, saved, snapshot, cursor, stage, reply, dest>>
Crash ==
    /\ phase \notin {"idle", "final"}
    /\ phase' = "idle" /\ pin' = 0 /\ part' = disk
    /\ syncing' = FALSE /\ snapshot' = Empty
    /\ stage' = Idle /\ cursor' = Zero /\ reply' = Zero
    /\ UNCHANGED <<remote, disk, saved, flags, dest>>
Verify ==
    /\ phase = "active" /\ ~syncing /\ \A w \in Workers : flags[w] /\ stage[w] = "done"
    /\ phase' = "verified"
    /\ UNCHANGED <<remote, pin, part, disk, saved, flags, syncing, snapshot,
                   cursor, stage, reply, dest>>
Rename ==
    /\ phase = "verified" /\ phase' = "final" /\ dest' = part
    /\ saved' = 0 /\ flags' = Empty
    /\ UNCHANGED <<remote, pin, part, disk, syncing, snapshot, cursor, stage, reply>>
Next ==
    \/ Change \/ Probe \/ Lock \/ Resume \/ Crash \/ Sync \/ Publish \/ Verify \/ Rename
    \/ \E w \in Workers : Open(w) \/ Receive(w) \/ Land(w)
                         \/ Drop(w) \/ WriteError(w) \/ Complete(w)
    \/ phase = "final" /\ UNCHANGED vars

NoMixedVersions ==
    phase = "final" => \E v \in 1..3 :
        Size(v) = Size(pin) /\ \A i \in 1..Size(pin) : dest[i] = Source(v, i)
CheckpointSound ==
    \A w \in Workers : flags[w] =>
        \A i \in First(w)..Last(w, saved) : disk[i] = Source(saved, i)
WriteFailureWins ==
    \A w \in Workers : stage[w] = "open" =>
        \A i \in First(w)..Position(w) : part[i] # 0
FinalComplete ==
    phase = "final" => \A i \in 1..Size(pin) : dest[i] = Source(pin, i)
=============================================================================
