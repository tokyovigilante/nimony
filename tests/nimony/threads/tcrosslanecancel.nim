# `requestCancel`: one lane takes back an op another lane submitted.
#
# The ops are readiness polls on one end of a socketpair that nobody writes
# to, so without the cancel they would never complete. A pool task arms or
# cancels on a worker lane; the main thread works on the trailing lane.
#
# POSIX only (raw socket constants); elsewhere the expected output is printed.

# `job` is handed to one worker at a time, through `jobDone`.
{.feature: "assumeSync".}

when defined(windows):
  import std/syncio
  echo "parked worker lane: res_is_ECancelled=true op=opPollAdd fd_ok=true prompt=true"
  echo "fd still open: read=1"
  echo "completed op, other lane: extra=0"
  echo "completed op, trailing lane: cancelled=0 extra=0"
  echo "stale request after fd reuse: reused=true extra=0"
  echo "newer op still armed: res_is_ECancelled=true"
  echo "op queued behind a full batch: res_is_ECancelled=true"
  echo "worker's own lane: cancelled=1 res_is_ECancelled=true"
  echo "trailing lane, from its driver: cancelled=0 res_is_ECancelled=true"
  echo "no such lane: -1 -1"
  echo "busy lane, stale requests: retry list bounded=true"
  echo "op pushed back behind its request's mark: cancelled=true"
else:
  import std / [ioring, threadpool, atomics, assertions, syncio]
  import std/ioring/core/backend   # gOpQueues: the retry list, a push-back
  import std/ioring/core/types     # OpContext
  import std/posix/posix

  const
    AF_UNIX = 1.cint
    SOCK_STREAM = (when defined(illumos): 2.cint else: 1.cint)

  proc socketpair(domain, typ, protocol: cint;
                  sv: ptr UncheckedArray[cint]): cint {.importc: "socketpair".}
  proc sendto(s: cint; buf: pointer; len: int; flags: cint;
              dest: nil pointer; destLen: cint): int {.importc: "sendto".}

  proc mkPair(): (cint, cint) =
    var fds = default(array[2, cint])
    if socketpair(AF_UNIX, SOCK_STREAM, 0,
                  cast[ptr UncheckedArray[cint]](addr fds)) != 0:
      quit "socketpair failed"
    setNonBlocking(fds[0])
    setNonBlocking(fds[1])
    result = (fds[0], fds[1])

  proc poke(fd: cint) =
    var x = 'x'
    assert sendto(fd, addr x, 1, 0, nil, 0) == 1

  # ---------------------------------------------------- work on a pool lane ---

  type
    JobKind = enum jkArm, jkCancel, jkArmCancel
    Job = object of CoroutineBase
      kind: JobKind
      fd: cint
      lane: int
      id: SeqNum
      res: int

  var job = default(Job)
  var jobDone: int   # accessed atomically

  proc jobStep(coro: ptr CoroutineBase): Continuation {.nimcall.} =
    let j = cast[ptr Job](coro)
    case j.kind
    of jkArm:
      j.lane = ioLane()
      j.id = submitPollAdd(j.fd, never, {evRead})
    of jkCancel:
      discard requestCancel(j.lane, j.fd, j.id)
    of jkArmCancel:
      j.lane = ioLane()
      j.id = submitPollAdd(j.fd, never, {evRead})
      j.res = requestCancel(j.lane, j.fd, j.id)
    atomicStore(jobDone, 1, moRelease)
    result = Continuation(fn: nil, env: nil)

  proc onWorker(kind: JobKind; fd: cint; lane = 0; id = SeqNum(0)) =
    ## Run one job on a pool worker and wait for it.
    job.kind = kind
    job.fd = fd
    job.lane = lane
    job.id = id
    atomicStore(jobDone, 0, moRelaxed)
    submit(Continuation(fn: jobStep, env: cast[ptr CoroutineBase](addr job)))
    while atomicLoad(jobDone, moAcquire) == 0: discard
    if kind != jkCancel: assert job.lane != ioLane()

  # ------------------------------------------------------------- draining ---

  var comps = default(array[16, IoCompletion])

  proc waitForFd(fd: cint; ms: int; c: var IoCompletion): bool =
    ## The next completion on `fd` within `ms`; other completions are dropped.
    let until = afterMs(ms)
    while not expired(until):
      let n = pollCompletions(comps)
      for i in 0 ..< n:
        if comps[i].fd == fd:
          c = comps[i]
          return true
    result = false

  proc countFor(ms: int): int =
    ## How many completions arrive within `ms`.
    result = 0
    let until = afterMs(ms)
    while not expired(until):
      result += pollCompletions(comps)

  # ---------------------------------------------------------------- tests ---

  block parkedWorkerLane:
    # The worker that armed the poll goes back to waiting in its backend; the
    # request has to reach it there.
    let (a, b) = mkPair()
    onWorker(jkArm, a)
    discard countFor(20)
    let start = monoNow()
    assert requestCancel(job.lane, a, job.id) == 0   # queued, not done here
    var c = default(IoCompletion)
    assert waitForFd(a, 2000, c)
    let elapsed = millisUntil(monoNow(), start)
    echo "parked worker lane: res_is_ECancelled=", c.result == ECancelled,
         " op=", c.op, " fd_ok=", c.fd == a, " prompt=", elapsed < 200
    # Cancelled, not closed: a read on `a` still works.
    poke(b)
    var buf = default(array[4, char])
    discard submitRead(a, addr buf[0], buf.len, afterMs(2000))
    assert waitForFd(a, 2000, c)
    echo "fd still open: read=", c.result
    closeFd(a); closeFd(b)

  block completedOtherLane:
    # The poll fired before the cancel arrived: its one completion stands and
    # the request adds nothing.
    let (a, b) = mkPair()
    onWorker(jkArm, a)
    poke(b)
    var c = default(IoCompletion)
    assert waitForFd(a, 2000, c)
    assert c.result >= 0 and evRead in c.readyEvents
    discard requestCancel(job.lane, a, job.id)
    echo "completed op, other lane: extra=", countFor(30)
    closeFd(a); closeFd(b)

  block completedOwnLane:
    let (a, b) = mkPair()
    let id = submitPollAdd(a, never, {evRead})
    poke(b)
    var c = default(IoCompletion)
    assert waitForFd(a, 2000, c)
    let cancelled = requestCancel(ioLane(), a, id)
    echo "completed op, trailing lane: cancelled=", cancelled, " extra=", countFor(30)
    closeFd(a); closeFd(b)

  block staleAfterReuse:
    # The request names an op on a descriptor that has since been closed and
    # handed out again, and a new op is armed on the new descriptor. It must be
    # left alone.
    let (a, b) = mkPair()
    let oldId = submitPollAdd(a, never, {evRead})
    poke(b)
    var c = default(IoCompletion)
    assert waitForFd(a, 2000, c)
    closeFd(a); closeFd(b)
    let (a2, b2) = mkPair()
    let newId = submitPollAdd(a2, never, {evRead})
    discard countFor(5)                    # the new poll is issued
    onWorker(jkCancel, a, ioLane(), oldId)
    echo "stale request after fd reuse: reused=", a2 == a,
         " extra=", countFor(30)
    onWorker(jkCancel, a2, ioLane(), newId)
    assert waitForFd(a2, 2000, c)
    echo "newer op still armed: res_is_ECancelled=", c.result == ECancelled
    closeFd(a2); closeFd(b2)

  block queuedBehindBatch:
    # The request arrives while its op is still queued behind more ops than one
    # poll issues. It has to wait for the op rather than be dropped.
    let (a, b) = mkPair()
    for i in 0 ..< 300:
      discard submitTimeout(afterMs(1))
    let id = submitPollAdd(a, never, {evRead})
    onWorker(jkCancel, a, ioLane(), id)
    var c = default(IoCompletion)
    assert waitForFd(a, 2000, c)
    echo "op queued behind a full batch: res_is_ECancelled=", c.result == ECancelled
    discard countFor(20)
    closeFd(a); closeFd(b)

  block workerOwnLane:
    # On a worker, a request for its own lane is acted on in place.
    let (a, b) = mkPair()
    onWorker(jkArmCancel, a)
    var c = default(IoCompletion)
    assert waitForFd(a, 2000, c)
    echo "worker's own lane: cancelled=", job.res,
         " res_is_ECancelled=", c.result == ECancelled
    closeFd(a); closeFd(b)

  block trailingLane:
    # The trailing lane is shared by every non-worker thread, so even its
    # driver's request is queued and acted on at its next poll.
    let (a, b) = mkPair()
    let id = submitPollAdd(a, never, {evRead})
    let cancelled = requestCancel(ioLane(), a, id)
    var c = default(IoCompletion)
    assert waitForFd(a, 2000, c)
    echo "trailing lane, from its driver: cancelled=", cancelled,
         " res_is_ECancelled=", c.result == ECancelled
    closeFd(a); closeFd(b)

  block noSuchLane:
    echo "no such lane: ", requestCancel(-1, 0, SeqNum(0)), " ",
         requestCancel(ioLanes(), 0, SeqNum(0))

  block retryBound:
    # The lane's backlog never drops below one drain batch, so its op queue is
    # never empty; requests for ops that do not exist must still be dropped
    # once the lane has dequeued past where they were posted, not re-checked
    # on every poll for ever.
    var most = 0
    for it in 0 ..< 3000:
      for k in 0 ..< 260:
        discard submitNop(never)
      discard requestCancel(ioLane(), 5.cint, SeqNum(0xFFFF_FFF0'u32))
      discard pollCompletions(comps)
      most = max(most, gOpQueues[ioLane()].pendingCancels)
    while pollCompletions(comps) > 0: discard
    echo "busy lane, stale requests: retry list bounded=", most < 500

  block pushedBack:
    # io_uring pushes an op it dequeued but found no SQE for back behind the
    # backlog. A request marked before that, but seen by the lane only after
    # a poll with no requests pending, must still wait for the op instead of
    # being dropped at its old mark. Modelled on the trailing lane with the
    # queue calls io_uring makes, so it runs on every backend.
    while pollCompletions(comps) > 0: discard
    let lane = ioLane()
    let (a, b) = mkPair()
    let id = submitPollAdd(a, never, {evRead})
    discard gOpQueues[lane].tryPostCancel(a, id)   # marked now
    var reqs: seq[CancelRequest] = @[]
    gOpQueues[lane].takeCancels(reqs)
    assert reqs.len == 1
    var op = default(array[1, OpContext])
    assert gOpQueues[lane].tryBulkDequeue(1, op) == 1
    assert op[0].seqnum == id
    for k in 0 ..< 300:
      discard submitNop(never)
    gOpQueues[lane].requeue(op[0])      # behind the 300
    discard pollCompletions(comps)      # a poll with no request pending
    gOpQueues[lane].retryCancel(reqs[0])
    var c = default(IoCompletion)
    let got = waitForFd(a, 1500, c)
    echo "op pushed back behind its request's mark: cancelled=",
         got and c.result == ECancelled
    closeFd(a); closeFd(b)
    while pollCompletions(comps) > 0: discard
