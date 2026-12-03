--------------------------- MODULE LeaseFencing ---------------------------
EXTENDS Naturals

CONSTANTS Scheme, Scenarios, PostOffers
ASSUME /\ Scheme \in {"Current", "Fixed", "Weakened"}
       /\ Scenarios \subseteq {"same", "different", "later"} /\ Scenarios # {}
       /\ PostOffers \in {1, 2}

VARIABLES pc, timeline, scenario, db, lostLease, freshLease, lostClaim, freshClaim,
          observations, sink
vars == <<pc, timeline, scenario, db, lostLease, freshLease, lostClaim, freshClaim,
          observations, sink>>

\* Mint labels represent distinct draws, including draws on the lost branch.
Ref(owner, epoch, mint) ==
    [partition |-> 2, owner |-> owner, epoch |-> epoch,
     nonce |-> IF Scheme = "Fixed" THEN mint ELSE 0]

Baseline == [lease |-> Ref("A", 1, 1), live |-> TRUE, revision |-> 1,
             status |-> "runnable", attempt |-> 0, token |-> 0]
Init ==
    /\ pc = "expire baseline" /\ timeline = 1 /\ scenario = "undecided"
    /\ db = Baseline /\ lostLease = Baseline.lease /\ freshLease = Baseline.lease
    /\ lostClaim = [attempt |-> 0, token |-> 0]
    /\ freshClaim = lostClaim
    /\ observations = [lostOwnerDelta |-> 0, freshOwnerDelta |-> 0,
                        lostWorkerChanged |-> FALSE, freshWorkerChanged |-> FALSE]
    /\ sink = [deliveries |-> 0, receipt |-> FALSE, admissions |-> 0]

\* All probe writes present the current revision and the modeled workflow key.
Authorized(ref) ==
    /\ db.live /\ ref.partition = db.lease.partition /\ ref.owner = db.lease.owner
    /\ (Scheme = "Weakened" \/ ref.epoch = db.lease.epoch)
    /\ ref.nonce = db.lease.nonce

Expire ==
    /\ pc \in {"expire baseline", "expire reissue"}
    /\ db' = [db EXCEPT !.live = FALSE]
    /\ pc' = IF timeline = 1 THEN "source acquire" ELSE "later acquire"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, lostClaim, freshClaim, observations, sink>>

\* All scheduled non-stuttering acquisitions follow expiry.
Acquire(owner, mint) ==
    [db EXCEPT !.lease = Ref(owner, db.lease.epoch + 1, mint), !.live = TRUE]

SourceAcquire ==
    /\ pc = "source acquire" /\ ~db.live
    /\ db' = Acquire("B", 2) /\ lostLease' = db'.lease
    /\ pc' = "schedule"
    /\ UNCHANGED <<timeline, scenario, freshLease, lostClaim, freshClaim, observations, sink>>

Writer == IF timeline = 1 THEN lostLease ELSE freshLease
Schedule ==
    /\ pc = "schedule" /\ Authorized(Writer) /\ db.status = "runnable"
    /\ db' = [db EXCEPT !.status = "waiting", !.revision = @ + 1]
    /\ pc' = "create attempt"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, lostClaim, freshClaim, observations, sink>>

CreateAttempt ==
    /\ pc = "create attempt" /\ Authorized(Writer) /\ db.status = "waiting" /\ db.attempt = 0
    /\ db' = [db EXCEPT !.attempt = @ + 1, !.status = "dispatchable", !.revision = @ + 1]
    /\ pc' = "claim"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, lostClaim, freshClaim, observations, sink>>

Claim ==
    /\ pc = "claim" /\ db.status = "dispatchable" /\ db.attempt = 1
    \* Two independent UUID mint events, abstracted by distinct token atoms 1 and 2.
    /\ db' = [db EXCEPT !.token = IF timeline = 1 THEN 1 ELSE 2, !.status = "claimed"]
    /\ lostClaim' = IF timeline = 1 THEN [attempt |-> db'.attempt, token |-> db'.token]
                                    ELSE lostClaim
    /\ freshClaim' = IF timeline = 2 THEN [attempt |-> db'.attempt, token |-> db'.token]
                                     ELSE freshClaim
    /\ pc' = IF timeline = 1 THEN "cut" ELSE "stale worker"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, observations, sink>>

Promote ==
    /\ pc = "cut" /\ sink.deliveries = 1
    /\ timeline' = 2 /\ pc' = "reissue"
    \* Restore the replayed prefix. Its absolute deadline has already passed.
    /\ db' = [Baseline EXCEPT !.live = FALSE]
    /\ UNCHANGED <<scenario, lostLease, freshLease, lostClaim, freshClaim, observations, sink>>

Reissue ==
    /\ pc = "reissue" /\ ~db.live
    /\ \E s \in Scenarios :
          /\ scenario' = s
          /\ db' = Acquire(IF s = "different" THEN "C" ELSE "B", 3)
          /\ pc' = IF s = "later" THEN "expire reissue" ELSE "stale owner"
    /\ freshLease' = db'.lease
    /\ UNCHANGED <<timeline, lostLease, lostClaim, freshClaim, observations, sink>>

LaterAcquire ==
    /\ pc = "later acquire" /\ ~db.live
    /\ db' = Acquire("B", 4) /\ freshLease' = db'.lease
    /\ pc' = "stale owner"
    /\ UNCHANGED <<timeline, scenario, lostLease, lostClaim, freshClaim, observations, sink>>

OwnerWrite(ref) ==
    IF Authorized(ref) THEN [db EXCEPT !.revision = @ + 1] ELSE db

StaleOwner ==
    /\ pc = "stale owner" /\ db' = OwnerWrite(lostLease)
    /\ observations' = [observations EXCEPT !.lostOwnerDelta = db'.revision - db.revision]
    /\ pc' = "fresh owner"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, lostClaim, freshClaim, sink>>

FreshOwner ==
    /\ pc = "fresh owner" /\ db' = OwnerWrite(freshLease)
    /\ observations' = [observations EXCEPT !.freshOwnerDelta = db'.revision - db.revision]
    /\ pc' = "schedule"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, lostClaim, freshClaim, sink>>

Result(claim) ==
    IF db.status = "claimed" /\ claim.attempt = db.attempt /\ claim.token = db.token
    THEN [db EXCEPT !.status = "recorded", !.revision = @ + 1]
    ELSE db

StaleWorker ==
    /\ pc = "stale worker" /\ db' = Result(lostClaim)
    /\ observations' = [observations EXCEPT !.lostWorkerChanged = db' # db]
    /\ pc' = "fresh worker"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, lostClaim, freshClaim, sink>>

FreshWorker ==
    /\ pc = "fresh worker" /\ db' = Result(freshClaim)
    /\ observations' = [observations EXCEPT !.freshWorkerChanged = db' # db]
    /\ pc' = "done"
    /\ UNCHANGED <<timeline, scenario, lostLease, freshLease, lostClaim, freshClaim, sink>>

\* Separate store/key. A repeated request observes the surviving receipt.
Deliver ==
    /\ sink.deliveries < (IF timeline = 1 THEN 1 ELSE 1 + PostOffers)
    /\ sink' = [deliveries |-> sink.deliveries + 1, receipt |-> TRUE,
                admissions |-> IF sink.receipt THEN sink.admissions ELSE sink.admissions + 1]
    /\ UNCHANGED <<pc, timeline, scenario, db, lostLease, freshLease, lostClaim, freshClaim, observations>>

Finished == pc = "done" /\ sink.deliveries = 1 + PostOffers
Next == Expire \/ SourceAcquire \/ Schedule \/ CreateAttempt \/ Claim \/ Promote
        \/ Reissue \/ LaterAcquire \/ StaleOwner \/ FreshOwner \/ StaleWorker
        \/ FreshWorker \/ Deliver \/ (Finished /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoStaleLeaseEffect == observations.lostOwnerDelta = 0
NoStaleWorkerEffect == ~observations.lostWorkerChanged
NoDuplicateAdmission == sink.admissions <= 1
FreshProgress == <>(Finished /\ observations.freshOwnerDelta = 1
                    /\ observations.freshWorkerChanged /\ db.status = "recorded")
MeasuredContinuation == <>(Finished /\ observations.lostOwnerDelta = 1
                           /\ db.revision = 6 /\ sink.admissions = 1)
=============================================================================
