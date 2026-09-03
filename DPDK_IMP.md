# Smallest DPDK throughput improvement

## Recommendation

Batch the valid sFlow payloads produced by one `rte_eth_rx_burst()` into one existing
`ReceiveBatch`, then call `enqueueBatch()` once for that burst.

Do not start by adding RX queues, changing checksum validation, implementing zero-copy
ownership, or increasing `DPDK_BURST_SIZE`. Those are larger or less targeted changes. The
current DPDK path already receives 32 mbufs at a time, but it discards that batching benefit
when it calls `enqueuePayload()` separately for every accepted packet.

At 3 M packets/s, the current DPDK path can perform approximately 3 million of each of the
following operations per second:

- allocate a `ReceiveBatch::payloads` vector;
- allocate/insert a queue node;
- increment the round-robin atomic;
- lock and unlock a worker queue;
- notify a worker condition variable.

With full 32-packet RX bursts, burst batching reduces those dispatch operations to about
93,750 per second, or by up to 32x. Packet parsing and the required payload copy remain
unchanged. This directly shortens the time before the next `rte_eth_rx_burst()` and therefore
targets both NIC `imissed`/`rx_nombuf` loss and application queue pressure.

This also makes the DPDK handoff match the already faster normal-socket path, which builds one
`ReceiveBatch` from as many as 32 datagrams before enqueueing it.

## Minimal implementation

Only `FlowLinkUsageCollector::runDpdkReceiver()` needs a behavioral change.

1. Create a `ReceiveBatch batch` and a payload-byte counter for every non-empty RX burst.
2. Pass the batch into `processMbuf`, including its recursive reassembly call.
3. Replace the per-packet `enqueuePayload()` call with an append to the batch's payload slab
   and `packets` span array.
4. After all mbufs in the burst have been processed, update the receive counters and call
   `enqueueBatch()` once if the batch is non-empty.

The core replacement should look like this (illustrative; the existing reject/free paths stay
as they are):

```cpp
// Add ReceiveBatch& batch and uint64_t& payloadBytes to processMbuf's arguments.
const size_t offset = batch.payloads.size();
const size_t paddedLength =
    (payloadLength + alignof(uint32_t) - 1) & ~(alignof(uint32_t) - 1);

batch.payloads.resize(offset + paddedLength);
std::memcpy(batch.payloads.data() + offset, payload, payloadLength);
batch.packets[batch.packetCount++] = {
    static_cast<uint32_t>(offset), static_cast<uint32_t>(payloadLength)};
payloadBytes += payloadLength;
```

The receive-loop portion becomes conceptually:

```cpp
const uint16_t received = rte_eth_rx_burst(
    state.portId, DPDK_RX_QUEUE_ID, mbufs.data(), DPDK_BURST_SIZE);
if (received == 0)
{
    rte_pause();
    continue;
}

ReceiveBatch batch;
uint64_t payloadBytes = 0;
batch.payloads.reserve(static_cast<size_t>(received) * state.mtu);

for (uint16_t i = 0; i < received; ++i)
{
    processMbuf(processMbuf, mbufs[i], false, batch, payloadBytes);
    mbufs[i] = nullptr;
}

if (batch.packetCount != 0)
{
    receivedPacketNumFromSocket.fetch_add(batch.packetCount, std::memory_order_relaxed);
    m_receivedPayloadBytes.fetch_add(payloadBytes, std::memory_order_relaxed);
    enqueueBatch(std::move(batch), numWorkers);
}
```

The recursive fragment-completion call must forward the same batch:

```cpp
self(self, complete, true, batch, payloadBytes);
```

`DPDK_BURST_SIZE` and `MAX_RECEIVE_BATCH` are both currently 32, so an RX burst cannot
overflow `ReceiveBatch::packets`: each input mbuf can produce at most one completed UDP
datagram. Add a compile-time guard near the constants so this assumption cannot silently
break later:

```cpp
static_assert(DPDK_BURST_SIZE <= MAX_RECEIVE_BATCH);
```

Because `MAX_RECEIVE_BATCH` is currently declared below the DPDK constants, either move that
constant above both users or place the assertion after the `ReceiveBatch` declarations. This
is a safety-only adjustment, not part of the throughput gain.

`enqueuePayload()` can remain temporarily to minimize the patch. Once the change is verified,
it can be removed from the `.cpp` and header because DPDK is its only caller.

## Preserved behavior

- mbufs are still freed on every existing success/reject path;
- fragmented IPv4 datagrams still use the same reassembly table and recursive validation;
- IP/UDP checksum validation and filtering are unchanged;
- each UDP payload is still copied once before its mbuf is freed;
- queue capacity continues to be measured in packets, because `SPSCQueue::tryPush()` uses
  `batch.packetCount`;
- enqueue failure continues to add the complete rejected packet count to `droppedPackets`;
- workers already iterate over every packet span in a `ReceiveBatch`, so no worker change is
  needed.

The scheduling granularity changes from one worker per packet to one worker per RX burst,
matching the socket backend. With sustained traffic there are enough bursts for round-robin
load balancing. A nearly full selected queue can reject a whole burst rather than individual
packets, so the benchmark must report application drops as well as NIC drops; the reduced
handoff overhead is expected to outweigh this at the configured queue capacity.

## Verification

Run the same optimized build, core pinning, NIC configuration, packet sizes, worker count,
queue capacity, and 3 M sFlow packets/s workload before and after the change. Record at least:

- offered packets and successfully processed packets;
- DPDK `ipackets`, `imissed`, `ierrors`, and `rx_nombuf`;
- application `droppedPackets` and per-worker processed counts;
- CPU utilization for the DPDK RX thread and workers;
- average `rte_eth_rx_burst()` occupancy, if a temporary benchmark counter is acceptable.

The first acceptance target is packet loss no worse than the normal socket's observed 4%,
with no checksum/filter/reassembly regression. The exact improvement cannot be guaranteed
from static inspection, so keep the patch only if the measurements show lower total loss.

If loss remains dominated by `imissed` after this change, the next investigation should be
software checksum work and RX-thread CPU/core/NUMA placement. If loss is instead dominated by
`droppedPackets`, worker processing or queue scheduling is the bottleneck; adding DPDK RX
queues will not fix it.
