-------------------------- MODULE MultiSegmentGcs --------------------------
EXTENDS Naturals, Sequences
CONSTANTS Fault, Joined

\* Slots 1 and 2 belong to GCS. Slot 3 is an unchanged HTTP sibling.
\* A nonzero slot represents a completed span together with its measured CRC.
Gcs == 1..2
Slots == 1..3
Empty == <<0, 0, IF Joined THEN 0 ELSE 4>>
Clear(a) == <<0, 0, a[3]>>
Invalidate(a) == IF Fault = "clearAll" THEN Empty ELSE Clear(a)
Size(v) == IF v = 3 THEN 4 ELSE 3
Good(a, v) == a[1] = v /\ a[2] = v
Full(a) == \A i \in Slots : a[i] # 0

VARIABLES remote, pin, phase, saved, durable, part, done, queue, invalid,
          dirty, digest, dest
vars == <<remote, pin, phase, saved, durable, part, done, queue, invalid,
          dirty, digest, dest>>

Init ==
    /\ remote = 1 /\ pin = 0 /\ phase = "idle" /\ saved = 0
    /\ durable = Empty /\ part = Empty /\ done = Empty /\ queue = <<>>
    /\ invalid = FALSE /\ dirty = FALSE /\ digest \in BOOLEAN /\ dest = Empty

Change ==
    /\ remote = 1 /\ remote' \in {2, 3}
    /\ UNCHANGED <<pin, phase, saved, durable, part, done, queue, invalid,
                  dirty, digest, dest>>

\* A different length moves the sibling. A different generation alone does not.
Resume ==
    LET reuse == IF saved = 0 \/ Size(saved) # Size(remote) THEN Empty
                 ELSE IF saved = remote \/ Fault = "reuse" THEN durable
                 ELSE Clear(durable)
    IN /\ phase = "idle" /\ phase' = "active" /\ pin' = remote
       /\ part' = reuse /\ done' = reuse /\ durable' = reuse /\ saved' = remote
       /\ UNCHANGED <<remote, queue, invalid, dirty, digest, dest>>

\* Enqueue only after the write succeeds. 9 denotes damaged data from a
\* matching generation. 5 denotes a wrong HTTP payload in digest mode.
Complete(i) ==
    /\ phase = "active" /\ part[i] = 0
    /\ (i = 3 \/ remote = pin \/ (Fault = "noGeneration" /\ Size(remote) = Size(pin)))
    /\ \E tag \in (IF i = 3 THEN (IF digest THEN {4, 5} ELSE {4}) ELSE {remote, 9}) :
           part' = [part EXCEPT ![i] = tag]
    /\ queue' = Append(queue, i)
    /\ UNCHANGED <<remote, pin, phase, saved, durable, done, invalid, dirty, digest, dest>>

\* A 404/412 or bad generation/checksum evidence can also occur without
\* a metadata change. Other workers can still report their completions.
SendInvalid ==
    /\ phase = "active" /\ \E i \in Gcs : part[i] = 0
    /\ phase' = "stopping" /\ queue' = Append(queue, 0)
    /\ UNCHANGED <<remote, pin, saved, durable, part, done, invalid, dirty, digest, dest>>
LateComplete(i) ==
    /\ phase = "stopping" /\ part[i] = 0
    /\ (i = 3 \/ (part[1] = 0 /\ part[2] = 0))
    /\ part' = [part EXCEPT ![i] = IF i = 3 THEN 4 ELSE pin]
    /\ queue' = Append(queue, i)
    /\ UNCHANGED <<remote, pin, phase, saved, durable, done, invalid, dirty, digest, dest>>

Receive ==
    /\ Len(queue) > 0
    /\ LET i == Head(queue)
       IN /\ queue' = Tail(queue)
          /\ invalid' = IF i = 0 THEN TRUE ELSE invalid
          /\ dirty' = TRUE
          /\ done' = IF i = 0 THEN (IF Fault = "defer" THEN done ELSE Invalidate(done))
                     ELSE IF invalid /\ i \in Gcs /\ Fault # "late"
                          THEN done ELSE [done EXCEPT ![i] = part[i]]
    /\ UNCHANGED <<remote, pin, phase, saved, durable, part, digest, dest>>

\* Serial checkpointer. The part sync and atomic save are one action here.
Tick ==
    /\ dirty /\ dirty' = FALSE /\ durable' = done
    /\ UNCHANGED <<remote, pin, phase, saved, part, done, queue, invalid, digest, dest>>
Close ==
    /\ phase = "stopping" /\ Len(queue) = 0
    /\ phase' = "failed" /\ durable' = Invalidate(done) /\ done' = Invalidate(done) /\ dirty' = FALSE
    /\ UNCHANGED <<remote, pin, saved, part, queue, invalid, digest, dest>>
Crash ==
    /\ phase \notin {"idle", "final"} /\ phase' = "idle" /\ pin' = 0
    /\ part' = Empty /\ done' = Empty /\ queue' = <<>> /\ invalid' = FALSE /\ dirty' = FALSE
    /\ UNCHANGED <<remote, saved, durable, digest, dest>>

Verify ==
    /\ phase = "active" /\ Full(done) /\ ~dirty
    /\ LET ok == Good(done, pin) \/ Fault = "skipCRC"
       IN /\ phase' = IF ok THEN "verified" ELSE "failed"
          /\ durable' = IF ok THEN durable ELSE Clear(done)
    /\ UNCHANGED <<remote, pin, saved, part, done, queue, invalid, dirty, digest, dest>>
Finalize ==
    /\ phase = "verified"
    /\ LET ok == ~digest \/ (Good(done, pin) /\ done[3] = 4) \/ Fault = "skipDigest"
       IN /\ phase' = IF ok THEN "final" ELSE "failed"
          /\ dest' = IF ok THEN part ELSE Empty
    /\ durable' = Empty /\ saved' = 0
    /\ UNCHANGED <<remote, pin, part, done, queue, invalid, dirty, digest>>

Next ==
    \/ Change \/ Resume \/ SendInvalid \/ Receive \/ Tick \/ Close \/ Crash
    \/ Verify \/ Finalize
    \/ \E i \in Slots : Complete(i) \/ LateComplete(i)
    \/ phase = "final" /\ UNCHANGED vars

\* An earlier checkpoint may survive until the first save after Invalid.
InvalidExcluded == invalid /\ ~dirty => durable[1] = 0 /\ durable[2] = 0
SiblingPreserved == invalid /\ ~dirty /\ Len(queue) = 0 => durable[3] = part[3]
GenerationPinned == \A i \in Gcs : part[i] \in {0, pin, 9}
JoinedComplete == phase = "final" => Good(dest, pin) /\ dest[3] = 4
=============================================================================
