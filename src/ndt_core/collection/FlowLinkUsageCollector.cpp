#include "ndt_core/collection/FlowLinkUsageCollector.hpp"
#include "../../../setting/AppConfig.hpp"
#include "common_types/GraphTypes.hpp"
#include "ndt_core/collection/Classifier.hpp"
#include "ndt_core/collection/TopologyAndFlowMonitor.hpp"
#include "ndt_core/power_management/DeviceConfigurationAndPowerManager.hpp"
#include "utils/Logger.hpp"
#include "utils/Utils.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <atomic>
#include <boost/graph/adjacency_list.hpp>
#include <boost/graph/detail/edge.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <deque>
#include <errno.h>
#include <exception>
#include <fcntl.h>
#include <future>
#include <initializer_list>
#include <linux/net_tstamp.h>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <nlohmann/json.hpp>
#include <optional>
#include <poll.h>
#include <pthread.h>
#include <random>
#include <set>
#include <spdlog/spdlog.h>
#include <sstream>
#include <stdexcept>
#include <stdio.h>
#include <stdlib.h>
#include <string>
#include <string_view>
#include <limits>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/uio.h>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <vector>

#ifndef NDTWIN_HAS_DPDK
#define NDTWIN_HAS_DPDK 0
#endif

#ifndef NDTWIN_USE_BLOCKING_RECVMMSG
#define NDTWIN_USE_BLOCKING_RECVMMSG 0
#endif

#if NDTWIN_HAS_DPDK
#include <rte_byteorder.h>
#include <rte_cycles.h>
#include <rte_eal.h>
#include <rte_errno.h>
#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_ip.h>
#include <rte_ip_frag.h>
#include <rte_lcore.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_pause.h>
#include <rte_udp.h>
#endif
struct iovec;

using namespace std;
using namespace std::chrono;
using json = nlohmann::json;

namespace sflow
{

struct FlowLinkUsageCollector::DpdkState
{
#if NDTWIN_HAS_DPDK
    struct ExtractorCounters
    {
        uint64_t filtered = 0;
        uint64_t malformed = 0;
        uint64_t ipChecksumFailures = 0;
        uint64_t udpChecksumFailures = 0;
        uint64_t expiredFragmentMbufs = 0;
    } counters;

    uint16_t portId = RTE_MAX_ETHPORTS;
    uint16_t rxDescriptors = 0;
    uint16_t mtu = 0;
    uint32_t collectorIpv4 = 0;
    rte_mempool* mbufPool = nullptr;
    rte_ip_frag_tbl* fragmentTable = nullptr;
    rte_ip_frag_death_row deathRow{};
    std::vector<char> payloadScratch;
    uint64_t fragmentTtlCycles = 0;
    uint64_t nextFragmentExpiry = 0;
    uint64_t nextStats = 0;
    bool ealInitialized = false;
    bool portConfigured = false;
    bool portStarted = false;
#endif
};

#if NDTWIN_HAS_DPDK
namespace
{
constexpr uint16_t DPDK_RX_QUEUE_ID = 0;
constexpr uint16_t DPDK_TX_QUEUE_COUNT = 0;
constexpr uint16_t DPDK_RX_QUEUE_COUNT = 1;
constexpr uint16_t DPDK_BURST_SIZE = 32;
constexpr uint32_t DPDK_MEMPOOL_CACHE_SIZE = 256;
constexpr uint32_t DPDK_FRAGMENT_BUCKET_ENTRIES = 16;

std::atomic_bool g_dpdkEalClaimed{false};

std::runtime_error
dpdkFailure(const char* api, int rc, std::string_view device)
{
    const int err = rc < 0 ? -rc : rte_errno;
    std::ostringstream message;
    message << api << " failed for DPDK device " << device << " (rc=" << rc
            << ", error=" << rte_strerror(err) << ')';
    return std::runtime_error(message.str());
}

bool
isVlanEtherType(uint16_t etherType)
{
    return etherType == RTE_ETHER_TYPE_VLAN || etherType == RTE_ETHER_TYPE_QINQ ||
           etherType == RTE_ETHER_TYPE_QINQ1 || etherType == RTE_ETHER_TYPE_QINQ2 ||
           etherType == RTE_ETHER_TYPE_QINQ3;
}

const void*
readMbuf(const rte_mbuf* mbuf, size_t offset, size_t length, void* scratch)
{
    if (offset > mbuf->pkt_len || length > mbuf->pkt_len - offset)
    {
        return nullptr;
    }
    return rte_pktmbuf_read(mbuf,
                            static_cast<uint32_t>(offset),
                            static_cast<uint32_t>(length),
                            scratch);
}

bool
isIpv4ChecksumValid(const rte_ipv4_hdr* header, size_t headerLength)
{
    if (headerLength < sizeof(rte_ipv4_hdr) || headerLength > 60)
    {
        return false;
    }

    alignas(rte_ipv4_hdr) std::array<uint8_t, 60> copy{};
    std::memcpy(copy.data(), header, headerLength);
    auto* copiedHeader = reinterpret_cast<rte_ipv4_hdr*>(copy.data());
    const rte_be16_t supplied = copiedHeader->hdr_checksum;
    copiedHeader->hdr_checksum = 0;
    return rte_ipv4_cksum(copiedHeader) == supplied;
}
} // namespace
#endif

FlowLinkUsageCollector::FlowLinkUsageCollector(
    std::shared_ptr<TopologyAndFlowMonitor> topologyAndFlowMonitor,
    std::shared_ptr<FlowRoutingManager> flowRoutingManager,
    std::shared_ptr<DeviceConfigurationAndPowerManager> deviceManager,
    std::shared_ptr<EventBus> eventBus,
    int mode,
    std::shared_ptr<ndtClassifier::Classifier> classifier)
    : m_sockfd(-1),
      m_topologyAndFlowMonitor(std::move(topologyAndFlowMonitor)),
      m_deviceConfigurationAndPowerManager(std::move(deviceManager)),
      m_eventBus(std::move(eventBus)),
      m_mode(static_cast<utils::DeploymentMode>(mode)),
      m_classifier(classifier)
{
    constexpr size_t expectedTotalFlows = 65536;
    constexpr size_t perShardReserve =
        (expectedTotalFlows + FLOW_TABLE_SHARD_COUNT - 1) / FLOW_TABLE_SHARD_COUNT;

    for (auto& shard : m_flowInfoTableShards)
    {
        shard.table.reserve(perShardReserve);
    }
}

FlowLinkUsageCollector::~FlowLinkUsageCollector()
{
    stop();
}

std::string_view
trim(std::string_view s)
{
    s.remove_prefix(std::min(s.find_first_not_of(" \t\n\r\f\v"), s.size()));
    s.remove_suffix(std::min(s.size() - s.find_last_not_of(" \t\n\r\f\v") - 1, s.size()));
    return s;
}

void
FlowLinkUsageCollector::populateIfIndexToOfportMap()
{
    std::unique_lock lock(m_ifIndexMapMutex); // Lock for writing
    m_ifIndexToOfportMap.clear();
    SPDLOG_LOGGER_INFO(Logger::instance(), "Populating ifIndex to OFPort map...");

    FILE* pipe = popen("sudo ovs-vsctl list interface", "r");
    if (!pipe)
    {
        SPDLOG_LOGGER_ERROR(Logger::instance(),
                            "popen() for ovs-vsctl failed: {}",
                            strerror(errno));
        return;
    }

    char buffer[256];
    std::string current_block_name_str;
    // uint32_t current_ifindex = 0;
    // uint32_t current_ofport = 0;
    bool in_block = false;

    // Temporary variables for parsing current interface block
    std::string temp_name_str;
    uint32_t temp_ifindex = 0;
    uint32_t temp_ofport = 0;
    std::string temp_type_str;

    while (fgets(buffer, sizeof(buffer), pipe) != nullptr)
    {
        std::string_view line(buffer);

        if (line.find("_uuid") != std::string_view::npos)
        {
            // Start of a new block, process the previous one if valid
            if (in_block && !temp_name_str.empty() && temp_ifindex > 0 && temp_ofport > 0 &&
                temp_ofport != 65534)
            {
                // We only care about ports that are not the "local" port (OFPP_LOCAL = 65534)
                // And typically sX-ethY pattern
                if (temp_name_str.rfind("s", 0) == 0 &&
                    temp_name_str.find("-eth") != std::string::npos)
                {
                    m_ifIndexToOfportMap[temp_ifindex] = temp_ofport;
                    SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                        "Mapped ifIndex: {} to OFPort: {} for Name: {}",
                                        temp_ifindex,
                                        temp_ofport,
                                        temp_name_str);
                }
                else
                {
                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "Skipping interface (not sX-ethY or local): Name: {}, "
                                        "ifIndex: {}, OFPort: {}",
                                        temp_name_str,
                                        temp_ifindex,
                                        temp_ofport);
                }
            }
            // Reset for new block
            temp_name_str.clear();
            temp_ifindex = 0;
            temp_ofport = 0;
            temp_type_str.clear();
            in_block = true;
            continue;
        }

        if (!in_block)
        {
            continue;
        }

        size_t colon_pos = line.find(':');
        if (colon_pos == std::string_view::npos)
        {
            continue;
        }

        std::string_view key = trim(line.substr(0, colon_pos));
        std::string_view value_sv = trim(line.substr(colon_pos + 1));

        // Remove quotes from value if present
        if (!value_sv.empty() && value_sv.front() == '"' && value_sv.back() == '"')
        {
            value_sv.remove_prefix(1);
            value_sv.remove_suffix(1);
        }
        std::string value(value_sv);

        if (key == "name")
        {
            temp_name_str = value;
        }
        else if (key == "ifindex")
        {
            try
            {
                temp_ifindex = std::stoul(value);
            }
            catch (const std::exception& e)
            {
                SPDLOG_LOGGER_WARN(Logger::instance(),
                                   "Failed to parse ifindex value '{}': {}",
                                   value,
                                   e.what());
            }
        }
        else if (key == "ofport")
        {
            try
            {
                temp_ofport = std::stoul(value);
            }
            catch (const std::exception& e)
            {
                SPDLOG_LOGGER_WARN(Logger::instance(),
                                   "Failed to parse ofport value '{}': {}",
                                   value,
                                   e.what());
            }
        }
        else if (key == "type")
        {
            temp_type_str = value;
        }
    }

    // Process the last block after EOF
    if (in_block && !temp_name_str.empty() && temp_ifindex > 0 && temp_ofport > 0 &&
        temp_ofport != 65534)
    {
        if (temp_name_str.rfind("s", 0) == 0 && temp_name_str.find("-eth") != std::string::npos)
        {
            m_ifIndexToOfportMap[temp_ifindex] = temp_ofport;
            SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                "Mapped ifIndex: {} to OFPort: {} for Name: {}",
                                temp_ifindex,
                                temp_ofport,
                                temp_name_str);
        }
        else
        {
            SPDLOG_LOGGER_TRACE(
                Logger::instance(),
                "Skipping interface (not sX-ethY or local): Name: {}, ifIndex: {}, OFPort: {}",
                temp_name_str,
                temp_ifindex,
                temp_ofport);
        }
    }

    int status = pclose(pipe);
    if (status == -1)
    {
        SPDLOG_LOGGER_ERROR(Logger::instance(), "pclose() failed: {}", strerror(errno));
    }
    else
    {
        if (WIFEXITED(status))
        {
            SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                "ovs-vsctl command exited with status {}",
                                WEXITSTATUS(status));
        }
        else
        {
            SPDLOG_LOGGER_WARN(Logger::instance(), "ovs-vsctl command exited abnormally");
        }
    }
    SPDLOG_LOGGER_INFO(Logger::instance(),
                       "Finished populating ifIndex to OFPort map. Size: {}",
                       m_ifIndexToOfportMap.size());
    for (const auto& pair : m_ifIndexToOfportMap)
    {
        SPDLOG_LOGGER_DEBUG(Logger::instance(),
                            "Final Map Entry: ifIndex {} -> OFPort {}",
                            pair.first,
                            pair.second);
    }
}

static inline pid_t
gettid_linux()
{
    return (pid_t)syscall(SYS_gettid);
}

static inline pid_t
getpid_linux()
{
    return (pid_t)getpid();
}

void
log_thread_ids(const char* tag)
{
    pid_t pid = getpid_linux();
    pid_t tid = gettid_linux();
    SPDLOG_LOGGER_INFO(Logger::instance(), "[{}] pid={} tid={}", tag, pid, tid);
}

void
updateAtomicMax(std::atomic_uint64_t& target, uint64_t value)
{
    uint64_t current = target.load(std::memory_order_relaxed);
    while (true)
    {
        const uint64_t desired = std::max(current, value);
        if (target.compare_exchange_weak(
                current, desired, std::memory_order_relaxed, std::memory_order_relaxed))
        {
            return;
        }
    }
}

void
FlowLinkUsageCollector::start(size_t numWorkers,
                              size_t queueCapacity,
                              bool enableControllerIntegration)
{
    SPDLOG_LOGGER_INFO(Logger::instance(), "Collector Starts Up");

#if !NDTWIN_HAS_DPDK
    if (AppConfig::USE_DPDK)
    {
        throw std::runtime_error(
            "AppConfig::USE_DPDK is true, but this binary was built without "
            "NDTWIN_ENABLE_DPDK");
    }
#endif

    if (m_mode == utils::MININET)
    {
        populateIfIndexToOfportMap();
    }

    if (enableControllerIntegration)
    {
        // Call All Destination When Initialize
        fetchAllDestinationPaths();
    }

    m_running.store(true);
    std::promise<void> startupPromise;
    std::future<void> startupFuture = startupPromise.get_future();
    m_pktRcvThread =
        thread(&FlowLinkUsageCollector::run, this, numWorkers, queueCapacity, std::move(startupPromise));

    try
    {
        startupFuture.get();
    }
    catch (...)
    {
        m_running.store(false);
        if (m_pktRcvThread.joinable())
        {
            m_pktRcvThread.join();
        }
        throw;
    }

    try
    {
        m_calAvgFlowSendingRateThreadPeriodically =
            thread(&FlowLinkUsageCollector::calAvgFlowSendingRatesPeriodically, this);
        // m_testCalAvgFlowSendingRatesRandomly =
        //     thread(&FlowLinkUsageCollector::testCalAvgFlowSendingRatesRandomly, this);
        m_purgeThread = thread(&FlowLinkUsageCollector::purgeIdleFlows, this);
        // m_calFlowPathByQueried = thread(&FlowLinkUsageCollector::calFlowPathByQueried, this);
    }
    catch (...)
    {
        stop();
        throw;
    }
}

void
FlowLinkUsageCollector::stop()
{
    this->m_running.store(false);

    SPDLOG_LOGGER_INFO(Logger::instance(), "Collector Stops");

    if (m_pktRcvThread.joinable())
    {
        m_pktRcvThread.join();
    }
    if (m_calAvgFlowSendingRateThreadPeriodically.joinable())
    {
        m_calAvgFlowSendingRateThreadPeriodically.join();
    }
    if (m_testCalAvgFlowSendingRatesRandomly.joinable())
    {
        m_testCalAvgFlowSendingRatesRandomly.join();
    }
    if (m_purgeThread.joinable())
    {
        m_purgeThread.join();
    }
    if (m_calFlowPathByQueried.joinable())
    {
        m_calFlowPathByQueried.join();
    }
}

constexpr size_t MAX_RECEIVE_BATCH = 128;

struct PacketSpan
{
    uint32_t offset;
    uint32_t length;
};

struct ReceiveBatch
{
    std::vector<char> payloads;
    std::array<PacketSpan, MAX_RECEIVE_BATCH> packets;
    uint16_t packetCount = 0;
};

#if NDTWIN_HAS_DPDK
static_assert(DPDK_BURST_SIZE <= MAX_RECEIVE_BATCH);
#endif

// Single-producer / single-consumer queue
template <typename T>
class SPSCQueue
{
  public:
    explicit SPSCQueue(size_t capacity)
        : m_capacity(capacity)
    {
    }

    bool tryPush(T&& item, const std::atomic_bool& running)
    {
        if (!running.load(std::memory_order_relaxed))
        {
            return false;
        }

        std::unique_lock<std::mutex> lk(m_mu);

        const size_t packetCount = item.packetCount;
        if (packetCount == 0 || packetCount > m_capacity - m_queuedPackets)
        {
            return false;
        }
        m_q.emplace_back(std::move(item));
        m_queuedPackets += packetCount;
        lk.unlock();
        m_cv_not_empty.notify_one();
        return true;
    }

    bool pop(T& out, const std::atomic_bool& running)
    {
        std::unique_lock<std::mutex> lk(m_mu);
        m_cv_not_empty.wait(lk, [&] { return !m_q.empty() || !running.load(); });
        if (m_q.empty())
        {
            return false; // stop and drained
        }
        m_queuedPackets -= m_q.front().packetCount;
        out = std::move(m_q.front());
        m_q.pop_front();
        lk.unlock();
        return true;
    }

    void notify_all()
    {
        m_cv_not_empty.notify_all();
    }

    size_t size()
    {
        std::lock_guard<std::mutex> lk(m_mu);
        return m_queuedPackets;
    }

  private:
    size_t m_capacity;
    size_t m_queuedPackets = 0;
    std::mutex m_mu;
    std::condition_variable m_cv_not_empty;
    std::deque<T> m_q;
};

bool
FlowLinkUsageCollector::enqueueBatch(ReceiveBatch&& batch, size_t numWorkers)
{
    if (batch.packetCount == 0 || numWorkers == 0)
    {
        return false;
    }

    const uint16_t packetCount = batch.packetCount;
    uint32_t busyQueueCount = 0;
    while(busyQueueCount < numWorkers)
    {
        const uint32_t rr = m_rr.fetch_add(1, std::memory_order_relaxed);
        const size_t qid = rr % numWorkers;
        if (m_queues[qid]->tryPush(std::move(batch), m_running))
        {
            m_enqueuedPackets.fetch_add(packetCount, std::memory_order_relaxed);
            m_enqueuedBatches.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        ++busyQueueCount;
    }
    droppedPackets.fetch_add(packetCount, std::memory_order_relaxed);
    return false;
}

bool
FlowLinkUsageCollector::enqueuePayload(const void* payload, size_t length, size_t numWorkers)
{
    if (payload == nullptr || length == 0 || length > BUFFER_SIZE || numWorkers == 0)
    {
        return false;
    }

    receivedPacketNumFromSocket.fetch_add(1, std::memory_order_relaxed);
    m_receivedPayloadBytes.fetch_add(length, std::memory_order_relaxed);
    ReceiveBatch batch;
    batch.payloads.resize(length);
    std::memcpy(batch.payloads.data(), payload, length);
    batch.packets[0] = {0, static_cast<uint32_t>(length)};
    batch.packetCount = 1;
    return enqueueBatch(std::move(batch), numWorkers);
}

void
FlowLinkUsageCollector::initializeSocketReceiver()
{
    m_sockfd = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (m_sockfd < 0)
    {
        throw std::runtime_error(std::string("socket() failed: ") + strerror(errno));
    }

    const int rcvbuf = 4 * 1024 * 1024;
    const int reuse = 1;
    const int one = 1;
    if (setsockopt(m_sockfd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf)) < 0)
    {
        SPDLOG_LOGGER_WARN(Logger::instance(), "setsockopt(SO_RCVBUF) failed: {}", strerror(errno));
    }
    if (setsockopt(m_sockfd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0)
    {
        SPDLOG_LOGGER_WARN(Logger::instance(), "setsockopt(SO_REUSEADDR) failed: {}", strerror(errno));
    }
    if (setsockopt(m_sockfd, SOL_SOCKET, SO_RXQ_OVFL, &one, sizeof(one)) < 0)
    {
        SPDLOG_LOGGER_WARN(Logger::instance(), "setsockopt(SO_RXQ_OVFL) failed: {}", strerror(errno));
    }

#if NDTWIN_USE_BLOCKING_RECVMMSG
    constexpr int RECEIVE_TIMEOUT_MS = 100;
    const timeval receiveTimeout{0, RECEIVE_TIMEOUT_MS * 1000};
    if (setsockopt(
            m_sockfd, SOL_SOCKET, SO_RCVTIMEO, &receiveTimeout, sizeof(receiveTimeout)) < 0)
    {
        const std::string error = strerror(errno);
        ::close(m_sockfd);
        m_sockfd = -1;
        throw std::runtime_error("setsockopt(SO_RCVTIMEO) failed: " + error);
    }
#else
    const int flags = fcntl(m_sockfd, F_GETFL, 0);
    if (flags < 0 || fcntl(m_sockfd, F_SETFL, flags | O_NONBLOCK) < 0)
    {
        const std::string error = strerror(errno);
        ::close(m_sockfd);
        m_sockfd = -1;
        throw std::runtime_error("fcntl() failed: " + error);
    }
#endif

    sockaddr_in bindAddr{};
    bindAddr.sin_family = AF_INET;
    bindAddr.sin_port = htons(SFLOW_PORT);
    bindAddr.sin_addr.s_addr = INADDR_ANY;
    if (::bind(m_sockfd, reinterpret_cast<sockaddr*>(&bindAddr), sizeof(bindAddr)) < 0)
    {
        const std::string error = strerror(errno);
        ::close(m_sockfd);
        m_sockfd = -1;
        throw std::runtime_error("bind(UDP/6343) failed: " + error);
    }

    int effectiveRcvbuf = 0;
    socklen_t effectiveRcvbufLength = sizeof(effectiveRcvbuf);
    if (getsockopt(m_sockfd,
                   SOL_SOCKET,
                   SO_RCVBUF,
                   &effectiveRcvbuf,
                   &effectiveRcvbufLength) < 0)
    {
        SPDLOG_LOGGER_WARN(Logger::instance(), "getsockopt(SO_RCVBUF) failed: {}", strerror(errno));
    }

#if NDTWIN_USE_BLOCKING_RECVMMSG
    SPDLOG_LOGGER_INFO(Logger::instance(),
                       "Socket sFlow receiver ready: port={}, requested_rcvbuf_bytes={}, "
                       "effective_rcvbuf_bytes={}, mode=blocking-recvmmsg, "
                       "receive_timeout_ms={}, batch_limit={}",
                       SFLOW_PORT,
                       rcvbuf,
                       effectiveRcvbuf,
                       RECEIVE_TIMEOUT_MS,
                       MAX_RECEIVE_BATCH);
#else
    SPDLOG_LOGGER_INFO(Logger::instance(),
                       "Socket sFlow receiver ready: port={}, requested_rcvbuf_bytes={}, "
                       "effective_rcvbuf_bytes={}, mode=polling-recvmmsg, "
                       "nonblocking=true, batch_limit={}",
                       SFLOW_PORT,
                       rcvbuf,
                       effectiveRcvbuf,
                       MAX_RECEIVE_BATCH);
#endif
}

void
FlowLinkUsageCollector::runSocketReceiver(size_t numWorkers)
{
    constexpr int BATCH_SIZE = static_cast<int>(MAX_RECEIVE_BATCH);
    std::vector<std::array<char, BUFFER_SIZE>> buffers(BATCH_SIZE);
    std::vector<iovec> iov(BATCH_SIZE);
    std::vector<mmsghdr> msgs(BATCH_SIZE);
    std::vector<sockaddr_in> srcAddrs(BATCH_SIZE);
    std::vector<std::array<char, CMSG_SPACE(sizeof(uint32_t))>> ctrls(BATCH_SIZE);

    for (int i = 0; i < BATCH_SIZE; ++i)
    {
        iov[i].iov_base = buffers[i].data();
        iov[i].iov_len = BUFFER_SIZE;
        msgs[i].msg_hdr.msg_iov = &iov[i];
        msgs[i].msg_hdr.msg_iovlen = 1;
        msgs[i].msg_hdr.msg_name = &srcAddrs[i];
        msgs[i].msg_hdr.msg_namelen = sizeof(sockaddr_in);
        msgs[i].msg_hdr.msg_control = ctrls[i].data();
        msgs[i].msg_hdr.msg_controllen = ctrls[i].size();
    }

#if NDTWIN_USE_BLOCKING_RECVMMSG
    constexpr int RECEIVE_FLAGS = MSG_WAITFORONE;
#else
    constexpr int RECEIVE_FLAGS = 0;
    pollfd pfd{m_sockfd.load(), POLLIN, 0};
#endif
    while (m_running.load(std::memory_order_relaxed))
    {
#if !NDTWIN_USE_BLOCKING_RECVMMSG
        const int ready = poll(&pfd, 1, 0);
        if (ready < 0)
        {
            if (errno == EINTR)
            {
                continue;
            }
            SPDLOG_LOGGER_ERROR(Logger::instance(), "poll() failed: {}", strerror(errno));
            break;
        }

        if (ready == 0)
        {
            continue;
        }
#endif

        const int received =
            recvmmsg(m_sockfd, msgs.data(), BATCH_SIZE, RECEIVE_FLAGS, nullptr);
        if (received < 0)
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                continue;
            }
#if NDTWIN_USE_BLOCKING_RECVMMSG
            if (errno == EINTR)
            {
                continue;
            }
#endif
            if (errno != EBADF)
            {
                SPDLOG_LOGGER_ERROR(Logger::instance(), "recvmmsg() failed: {}", strerror(errno));
            }
            break;
        }

        m_socketReceiveCalls.fetch_add(1, std::memory_order_relaxed);
        if (received == BATCH_SIZE)
        {
            m_socketFullBatches.fetch_add(1, std::memory_order_relaxed);
        }

        ReceiveBatch batch;
        size_t slabSize = 0;
        uint64_t payloadBytes = 0;
        for (int i = 0; i < received; ++i)
        {
            if (msgs[i].msg_len > 0)
            {
                slabSize += (msgs[i].msg_len + alignof(uint32_t) - 1) & ~(alignof(uint32_t) - 1);
                payloadBytes += msgs[i].msg_len;
            }
        }
        batch.payloads.resize(slabSize);

        size_t offset = 0;
        for (int i = 0; i < received; ++i)
        {
            if (msgs[i].msg_len > 0)
            {
                for (cmsghdr* cmsg = CMSG_FIRSTHDR(&msgs[i].msg_hdr); cmsg != nullptr;
                     cmsg = CMSG_NXTHDR(&msgs[i].msg_hdr, cmsg))
                {
                    if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SO_RXQ_OVFL)
                    {
                        uint32_t overflow = 0;
                        std::memcpy(&overflow, CMSG_DATA(cmsg), sizeof(overflow));
                        const uint32_t current = m_sockOvflDrops.load(std::memory_order_relaxed);
                        if (overflow > current)
                        {
                            m_sockOvflDrops.store(overflow, std::memory_order_relaxed);
                        }
                    }
                }

                std::memcpy(batch.payloads.data() + offset, buffers[i].data(), msgs[i].msg_len);
                batch.packets[batch.packetCount++] = {static_cast<uint32_t>(offset),
                                                      msgs[i].msg_len};
                offset += (msgs[i].msg_len + alignof(uint32_t) - 1) & ~(alignof(uint32_t) - 1);
            }

            msgs[i].msg_len = 0;
            msgs[i].msg_hdr.msg_controllen = ctrls[i].size();
            msgs[i].msg_hdr.msg_flags = 0;
            msgs[i].msg_hdr.msg_namelen = sizeof(sockaddr_in);
        }

        if (batch.packetCount > 0)
        {
            receivedPacketNumFromSocket.fetch_add(batch.packetCount, std::memory_order_relaxed);
            m_receivedPayloadBytes.fetch_add(payloadBytes, std::memory_order_relaxed);
            enqueueBatch(std::move(batch), numWorkers);
        }
    }
}

void
FlowLinkUsageCollector::initializeDpdkReceiver()
{
#if !NDTWIN_HAS_DPDK
    throw std::runtime_error("DPDK receiver requested in a non-DPDK build");
#else
    if (g_dpdkEalClaimed.exchange(true))
    {
        throw std::runtime_error("DPDK EAL can only be initialized once per process");
    }

    const std::string device(AppConfig::DPDK_DEVICE);
    try
    {
        if (device.empty() || AppConfig::DPDK_EAL_ARGS.empty())
        {
            throw std::runtime_error("DPDK_DEVICE and DPDK_EAL_ARGS must be configured");
        }

        m_dpdk = std::make_unique<DpdkState>();
        auto& state = *m_dpdk;

        std::vector<std::string> ealArguments;
        ealArguments.reserve(AppConfig::DPDK_EAL_ARGS.size() + 1);
        ealArguments.emplace_back("ndtwin-dpdk");
        for (const std::string& argument : AppConfig::DPDK_EAL_ARGS)
        {
            ealArguments.push_back(argument);
        }
        std::vector<char*> ealArgv;
        ealArgv.reserve(ealArguments.size());
        for (std::string& argument : ealArguments)
        {
            ealArgv.push_back(argument.data());
        }

        const int ealResult = rte_eal_init(static_cast<int>(ealArgv.size()), ealArgv.data());
        if (ealResult < 0)
        {
            throw dpdkFailure("rte_eal_init", ealResult, device);
        }
        state.ealInitialized = true;

        if (rte_eth_dev_count_avail() != 1)
        {
            throw std::runtime_error(
                "DPDK configuration must expose exactly one Ethernet device; check DPDK_EAL_ARGS");
        }
        int result = rte_eth_dev_get_port_by_name(device.c_str(), &state.portId);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_dev_get_port_by_name", result, device);
        }

        in_addr collectorAddress{};
        if (inet_pton(AF_INET,
                      std::string(AppConfig::DPDK_COLLECTOR_IPV4).c_str(),
                      &collectorAddress) != 1)
        {
            throw std::runtime_error("DPDK_COLLECTOR_IPV4 must be a valid IPv4 address");
        }
        state.collectorIpv4 = collectorAddress.s_addr;

        rte_eth_dev_info deviceInfo{};
        result = rte_eth_dev_info_get(state.portId, &deviceInfo);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_dev_info_get", result, device);
        }

        if (AppConfig::DPDK_MTU < deviceInfo.min_mtu || AppConfig::DPDK_MTU > deviceInfo.max_mtu ||
            AppConfig::DPDK_RX_DESCRIPTORS == 0 || AppConfig::DPDK_MBUF_COUNT == 0 ||
            AppConfig::DPDK_MAX_FRAGMENTED_FLOWS == 0 || AppConfig::DPDK_FRAGMENT_TTL_MS == 0 ||
            AppConfig::DPDK_MAX_UDP_PAYLOAD == 0 ||
            AppConfig::DPDK_MAX_UDP_PAYLOAD > BUFFER_SIZE ||
            AppConfig::DPDK_MAX_UDP_PAYLOAD > 65507)
        {
            throw std::runtime_error("Invalid DPDK receiver sizing configuration");
        }

        constexpr uint32_t maxIpv4HeaderLength = 60;
        if (AppConfig::DPDK_MTU <= maxIpv4HeaderLength)
        {
            throw std::runtime_error("DPDK_MTU is too small for IPv4 fragment reassembly");
        }
        const uint32_t fragmentPayload =
            ((AppConfig::DPDK_MTU - maxIpv4HeaderLength) / 8U) * 8U;
        const uint64_t requiredFragments =
            (static_cast<uint64_t>(AppConfig::DPDK_MAX_UDP_PAYLOAD) + sizeof(rte_udp_hdr) +
             fragmentPayload - 1) /
            fragmentPayload;
        if (requiredFragments > RTE_LIBRTE_IP_FRAG_MAX_FRAG)
        {
            throw std::runtime_error(
                "DPDK_MAX_UDP_PAYLOAD requires more fragments than this DPDK build supports");
        }

        int socketId = rte_eth_dev_socket_id(state.portId);
        if (socketId < 0)
        {
            socketId = static_cast<int>(rte_socket_id());
        }
        state.mtu = AppConfig::DPDK_MTU;
        state.rxDescriptors = AppConfig::DPDK_RX_DESCRIPTORS;
        state.payloadScratch.resize(AppConfig::DPDK_MAX_UDP_PAYLOAD);

        const uint64_t minimumMbufs = static_cast<uint64_t>(state.rxDescriptors) +
                                      DPDK_MEMPOOL_CACHE_SIZE + DPDK_BURST_SIZE +
                                      RTE_IP_FRAG_DEATH_ROW_MBUF_LEN +
                                      static_cast<uint64_t>(AppConfig::DPDK_MAX_FRAGMENTED_FLOWS) *
                                          RTE_LIBRTE_IP_FRAG_MAX_FRAG;
        if (minimumMbufs >= AppConfig::DPDK_MBUF_COUNT)
        {
            throw std::runtime_error(
                "DPDK_MBUF_COUNT cannot cover RX descriptors and worst-case retained fragments");
        }

        state.mbufPool = rte_pktmbuf_pool_create("ndtwin_sflow_pool",
                                                  AppConfig::DPDK_MBUF_COUNT,
                                                  DPDK_MEMPOOL_CACHE_SIZE,
                                                  0,
                                                  RTE_MBUF_DEFAULT_BUF_SIZE,
                                                  socketId);
        if (state.mbufPool == nullptr)
        {
            throw dpdkFailure("rte_pktmbuf_pool_create", -rte_errno, device);
        }

        rte_eth_conf portConfig{};
        portConfig.rxmode.mtu = state.mtu;
        portConfig.rxmode.offloads = deviceInfo.rx_offload_capa &
                                     (RTE_ETH_RX_OFFLOAD_CHECKSUM | RTE_ETH_RX_OFFLOAD_SCATTER);
        result = rte_eth_dev_configure(state.portId,
                                       DPDK_RX_QUEUE_COUNT,
                                       DPDK_TX_QUEUE_COUNT,
                                       &portConfig);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_dev_configure", result, device);
        }
        state.portConfigured = true;

        uint16_t txDescriptors = 0;
        result = rte_eth_dev_adjust_nb_rx_tx_desc(state.portId,
                                                   &state.rxDescriptors,
                                                   &txDescriptors);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_dev_adjust_nb_rx_tx_desc", result, device);
        }
        const uint64_t adjustedMinimumMbufs = static_cast<uint64_t>(state.rxDescriptors) +
                                              DPDK_MEMPOOL_CACHE_SIZE + DPDK_BURST_SIZE +
                                              RTE_IP_FRAG_DEATH_ROW_MBUF_LEN +
                                              static_cast<uint64_t>(
                                                  AppConfig::DPDK_MAX_FRAGMENTED_FLOWS) *
                                                  RTE_LIBRTE_IP_FRAG_MAX_FRAG;
        if (adjustedMinimumMbufs >= AppConfig::DPDK_MBUF_COUNT)
        {
            throw std::runtime_error(
                "Adjusted DPDK RX descriptors exceed the configured mbuf-pool capacity");
        }

        rte_eth_rxconf rxConfig = deviceInfo.default_rxconf;
        rxConfig.offloads = portConfig.rxmode.offloads;
        result = rte_eth_rx_queue_setup(state.portId,
                                        DPDK_RX_QUEUE_ID,
                                        state.rxDescriptors,
                                        socketId,
                                        &rxConfig,
                                        state.mbufPool);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_rx_queue_setup", result, device);
        }

        result = rte_eth_dev_set_mtu(state.portId, state.mtu);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_dev_set_mtu", result, device);
        }
        result = rte_eth_dev_start(state.portId);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_dev_start", result, device);
        }
        state.portStarted = true;

        const uint64_t tscHz = rte_get_tsc_hz();
        state.fragmentTtlCycles =
            (tscHz / 1000U) * static_cast<uint64_t>(AppConfig::DPDK_FRAGMENT_TTL_MS);
        if (state.fragmentTtlCycles == 0)
        {
            throw std::runtime_error("DPDK fragment TTL converts to zero TSC cycles");
        }
        state.fragmentTable = rte_ip_frag_table_create(AppConfig::DPDK_MAX_FRAGMENTED_FLOWS,
                                                        DPDK_FRAGMENT_BUCKET_ENTRIES,
                                                        AppConfig::DPDK_MAX_FRAGMENTED_FLOWS,
                                                        state.fragmentTtlCycles,
                                                        socketId);
        if (state.fragmentTable == nullptr)
        {
            throw dpdkFailure("rte_ip_frag_table_create", -rte_errno, device);
        }

        const uint64_t now = rte_get_tsc_cycles();
        state.nextFragmentExpiry = now + state.fragmentTtlCycles;
        state.nextStats = now + tscHz;
        rte_ether_addr mac{};
        result = rte_eth_macaddr_get(state.portId, &mac);
        if (result < 0)
        {
            throw dpdkFailure("rte_eth_macaddr_get", result, device);
        }
        SPDLOG_LOGGER_INFO(Logger::instance(),
                           "DPDK sFlow receiver ready on {} (port {}, MAC {:02x}:{:02x}:{:02x}:"
                           "{:02x}:{:02x}:{:02x}, MTU {}, RX descriptors {})",
                           device,
                           state.portId,
                           mac.addr_bytes[0],
                           mac.addr_bytes[1],
                           mac.addr_bytes[2],
                           mac.addr_bytes[3],
                           mac.addr_bytes[4],
                           mac.addr_bytes[5],
                           state.mtu,
                           state.rxDescriptors);
    }
    catch (...)
    {
        cleanupDpdkReceiver();
        throw;
    }
#endif
}

void
FlowLinkUsageCollector::runDpdkReceiver(size_t numWorkers)
{
#if !NDTWIN_HAS_DPDK
    (void)numWorkers;
    throw std::runtime_error("DPDK receiver requested in a non-DPDK build");
#else
    auto& state = *m_dpdk;
    std::array<rte_mbuf*, DPDK_BURST_SIZE> mbufs{};

    const auto drainDeathRow = [&state]() {
        if (state.deathRow.cnt != 0)
        {
            rte_ip_frag_free_death_row(&state.deathRow, 0);
            state.deathRow = {};
        }
    };
    const auto refreshStats = [this, &state]() {
        rte_eth_stats stats{};
        if (rte_eth_stats_get(state.portId, &stats) == 0)
        {
            m_sockOvflDrops.store(stats.imissed + stats.rx_nombuf, std::memory_order_relaxed);
            SPDLOG_LOGGER_INFO(Logger::instance(),
                               "DPDK RX: ipackets={}, imissed={}, ierrors={}, rx_nombuf={}, "
                               "filtered={}, malformed={}, ip_cksum_fail={}, udp_cksum_fail={}, "
                               "expired_fragment_mbufs={}",
                               stats.ipackets,
                               stats.imissed,
                               stats.ierrors,
                               stats.rx_nombuf,
                               state.counters.filtered,
                               state.counters.malformed,
                               state.counters.ipChecksumFailures,
                               state.counters.udpChecksumFailures,
                               state.counters.expiredFragmentMbufs);
        }
    };

    const auto processMbuf = [this, &state](auto&& self,
                                            rte_mbuf* mbuf,
                                            bool reassembled,
                                            ReceiveBatch& batch,
                                            uint64_t& payloadBytes) -> void {
        if (mbuf == nullptr)
        {
            return;
        }
        const auto rejectMalformed = [&state, mbuf]() {
            ++state.counters.malformed;
            rte_pktmbuf_free(mbuf);
        };
        const auto filter = [&state, mbuf]() {
            ++state.counters.filtered;
            rte_pktmbuf_free(mbuf);
        };

        rte_ether_hdr ethernetScratch{};
        const auto* ethernet = static_cast<const rte_ether_hdr*>(
            readMbuf(mbuf, 0, sizeof(ethernetScratch), &ethernetScratch));
        if (ethernet == nullptr)
        {
            rejectMalformed();
            return;
        }

        size_t l2Length = sizeof(rte_ether_hdr);
        uint16_t etherType = rte_be_to_cpu_16(ethernet->ether_type);
        for (int vlanCount = 0; vlanCount < 2 && isVlanEtherType(etherType); ++vlanCount)
        {
            rte_vlan_hdr vlanScratch{};
            const auto* vlan = static_cast<const rte_vlan_hdr*>(
                readMbuf(mbuf, l2Length, sizeof(vlanScratch), &vlanScratch));
            if (vlan == nullptr)
            {
                rejectMalformed();
                return;
            }
            etherType = rte_be_to_cpu_16(vlan->eth_proto);
            l2Length += sizeof(rte_vlan_hdr);
        }
        if (isVlanEtherType(etherType))
        {
            rejectMalformed();
            return;
        }
        if (etherType != RTE_ETHER_TYPE_IPV4)
        {
            filter();
            return;
        }

        rte_ipv4_hdr firstIpv4Header{};
        const auto* firstIpv4 = static_cast<const rte_ipv4_hdr*>(
            readMbuf(mbuf, l2Length, sizeof(firstIpv4Header), &firstIpv4Header));
        if (firstIpv4 == nullptr || (firstIpv4->version_ihl >> 4U) != 4)
        {
            rejectMalformed();
            return;
        }
        const size_t ipv4HeaderLength =
            static_cast<size_t>(firstIpv4->version_ihl & RTE_IPV4_HDR_IHL_MASK) *
            RTE_IPV4_IHL_MULTIPLIER;
        if (ipv4HeaderLength < sizeof(rte_ipv4_hdr) || ipv4HeaderLength > 60)
        {
            rejectMalformed();
            return;
        }

        alignas(rte_ipv4_hdr) std::array<uint8_t, 60> ipv4Scratch{};
        const auto* ipv4 = static_cast<const rte_ipv4_hdr*>(
            readMbuf(mbuf, l2Length, ipv4HeaderLength, ipv4Scratch.data()));
        if (ipv4 == nullptr)
        {
            rejectMalformed();
            return;
        }
        const size_t ipv4TotalLength = rte_be_to_cpu_16(ipv4->total_length);
        if (ipv4TotalLength < ipv4HeaderLength ||
            l2Length > mbuf->pkt_len || ipv4TotalLength > mbuf->pkt_len - l2Length)
        {
            rejectMalformed();
            return;
        }
        if (ipv4->dst_addr != state.collectorIpv4 || ipv4->next_proto_id != IPPROTO_UDP)
        {
            filter();
            return;
        }

        if (!reassembled)
        {
            const uint64_t ipChecksum = mbuf->ol_flags & RTE_MBUF_F_RX_IP_CKSUM_MASK;
            if (ipChecksum == RTE_MBUF_F_RX_IP_CKSUM_BAD ||
                (ipChecksum != RTE_MBUF_F_RX_IP_CKSUM_GOOD &&
                 !isIpv4ChecksumValid(ipv4, ipv4HeaderLength)))
            {
                ++state.counters.ipChecksumFailures;
                rte_pktmbuf_free(mbuf);
                return;
            }
        }

        if (!reassembled && rte_ipv4_frag_pkt_is_fragmented(ipv4))
        {
            if (mbuf->data_len < l2Length + ipv4HeaderLength && rte_pktmbuf_linearize(mbuf) != 0)
            {
                rejectMalformed();
                return;
            }
            auto* contiguousIpv4 =
                rte_pktmbuf_mtod_offset(mbuf, rte_ipv4_hdr*, static_cast<uint32_t>(l2Length));
            mbuf->l2_len = static_cast<uint16_t>(l2Length);
            mbuf->l3_len = static_cast<uint16_t>(ipv4HeaderLength);
            rte_mbuf* complete = rte_ipv4_frag_reassemble_packet(state.fragmentTable,
                                                                   &state.deathRow,
                                                                   mbuf,
                                                                   rte_get_tsc_cycles(),
                                                                   contiguousIpv4);
            if (complete == nullptr)
            {
                return; // fragment table accepted or released the mbuf
            }
            self(self, complete, true, batch, payloadBytes);
            return;
        }

        rte_udp_hdr udpScratch{};
        const size_t udpOffset = l2Length + ipv4HeaderLength;
        const auto* udp = static_cast<const rte_udp_hdr*>(
            readMbuf(mbuf, udpOffset, sizeof(udpScratch), &udpScratch));
        if (udp == nullptr)
        {
            rejectMalformed();
            return;
        }
        const size_t udpLength = rte_be_to_cpu_16(udp->dgram_len);
        if (udp->dst_port != rte_cpu_to_be_16(SFLOW_PORT) || udpLength < sizeof(rte_udp_hdr) ||
            udpLength > ipv4TotalLength - ipv4HeaderLength ||
            udpOffset > mbuf->pkt_len || udpLength > mbuf->pkt_len - udpOffset)
        {
            if (udp->dst_port != rte_cpu_to_be_16(SFLOW_PORT))
            {
                filter();
            }
            else
            {
                rejectMalformed();
            }
            return;
        }

        const size_t payloadLength = udpLength - sizeof(rte_udp_hdr);
        if (payloadLength == 0 || payloadLength > BUFFER_SIZE ||
            payloadLength > state.payloadScratch.size())
        {
            rejectMalformed();
            return;
        }

        if (udp->dgram_cksum != 0)
        {
            const uint64_t l4Checksum = mbuf->ol_flags & RTE_MBUF_F_RX_L4_CKSUM_MASK;
            const bool checksumOffloadBad =
                !reassembled && l4Checksum == RTE_MBUF_F_RX_L4_CKSUM_BAD;
            const bool needsSoftwareChecksum =
                reassembled || l4Checksum != RTE_MBUF_F_RX_L4_CKSUM_GOOD;
            if (checksumOffloadBad ||
                (needsSoftwareChecksum &&
                 rte_ipv4_udptcp_cksum_mbuf_verify(
                     mbuf, ipv4, static_cast<uint16_t>(udpOffset)) != 0))
            {
                ++state.counters.udpChecksumFailures;
                rte_pktmbuf_free(mbuf);
                return;
            }
        }

        const void* payload = readMbuf(mbuf,
                                       udpOffset + sizeof(rte_udp_hdr),
                                       payloadLength,
                                       state.payloadScratch.data());
        if (payload == nullptr)
        {
            rejectMalformed();
            return;
        }
        try
        {
            const size_t offset = batch.payloads.size();
            const size_t paddedLength =
                (payloadLength + alignof(uint32_t) - 1) & ~(alignof(uint32_t) - 1);
            batch.payloads.resize(offset + paddedLength);
            std::memcpy(batch.payloads.data() + offset, payload, payloadLength);
            batch.packets[batch.packetCount++] = {
                static_cast<uint32_t>(offset), static_cast<uint32_t>(payloadLength)};
            payloadBytes += payloadLength;
        }
        catch (...)
        {
            rte_pktmbuf_free(mbuf);
            throw;
        }
        rte_pktmbuf_free(mbuf);
    };

    while (m_running.load())
    {
        const uint64_t now = rte_get_tsc_cycles();
        drainDeathRow();
        if (now >= state.nextFragmentExpiry)
        {
            rte_ip_frag_table_del_expired_entries(state.fragmentTable, &state.deathRow, now);
            state.counters.expiredFragmentMbufs += state.deathRow.cnt;
            drainDeathRow();
            state.nextFragmentExpiry = now + state.fragmentTtlCycles;
        }
        if (now >= state.nextStats)
        {
            refreshStats();
            state.nextStats = now + rte_get_tsc_hz();
        }

        const uint16_t received =
            rte_eth_rx_burst(state.portId, DPDK_RX_QUEUE_ID, mbufs.data(), DPDK_BURST_SIZE);
        if (received == 0)
        {
            rte_pause();
            continue;
        }

        m_dpdkReceiveBursts.fetch_add(1, std::memory_order_relaxed);
        m_dpdkReceivedPackets.fetch_add(received, std::memory_order_relaxed);
        if (received == DPDK_BURST_SIZE)
        {
            m_dpdkFullBursts.fetch_add(1, std::memory_order_relaxed);
        }

        ReceiveBatch batch;
        uint64_t payloadBytes = 0;
        batch.payloads.reserve(static_cast<size_t>(received) * state.mtu);
        for (uint16_t i = 0; i < received; ++i)
        {
            try
            {
                processMbuf(processMbuf, mbufs[i], false, batch, payloadBytes);
            }
            catch (...)
            {
                for (uint16_t remaining = i + 1; remaining < received; ++remaining)
                {
                    rte_pktmbuf_free(mbufs[remaining]);
                    mbufs[remaining] = nullptr;
                }
                throw;
            }
            mbufs[i] = nullptr;
        }
        if (batch.packetCount != 0)
        {
            receivedPacketNumFromSocket.fetch_add(batch.packetCount, std::memory_order_relaxed);
            m_receivedPayloadBytes.fetch_add(payloadBytes, std::memory_order_relaxed);
            enqueueBatch(std::move(batch), numWorkers);
        }
    }

    drainDeathRow();
    refreshStats();
#endif
}

void
FlowLinkUsageCollector::cleanupDpdkReceiver()
{
#if NDTWIN_HAS_DPDK
    if (!m_dpdk)
    {
        return;
    }

    auto& state = *m_dpdk;
    if (state.portConfigured)
    {
        rte_eth_stats stats{};
        if (rte_eth_stats_get(state.portId, &stats) == 0)
        {
            m_sockOvflDrops.store(stats.imissed + stats.rx_nombuf, std::memory_order_relaxed);
            SPDLOG_LOGGER_INFO(Logger::instance(),
                               "DPDK final RX: ipackets={}, imissed={}, ierrors={}, rx_nombuf={}",
                               stats.ipackets,
                               stats.imissed,
                               stats.ierrors,
                               stats.rx_nombuf);
        }
    }
    if (state.fragmentTable != nullptr)
    {
        const uint64_t expiresAt = rte_get_tsc_cycles() + state.fragmentTtlCycles + 1;
        rte_ip_frag_table_del_expired_entries(state.fragmentTable, &state.deathRow, expiresAt);
        if (state.deathRow.cnt != 0)
        {
            rte_ip_frag_free_death_row(&state.deathRow, 0);
            state.deathRow = {};
        }
        rte_ip_frag_table_destroy(state.fragmentTable);
        state.fragmentTable = nullptr;
    }
    if (state.portStarted)
    {
        rte_eth_dev_stop(state.portId);
        state.portStarted = false;
    }
    if (state.portConfigured)
    {
        rte_eth_dev_close(state.portId);
        state.portConfigured = false;
    }
    if (state.mbufPool != nullptr)
    {
        rte_mempool_free(state.mbufPool);
        state.mbufPool = nullptr;
    }
    if (state.ealInitialized)
    {
        rte_eal_cleanup();
        state.ealInitialized = false;
    }
    m_dpdk.reset();
#endif
}

void
FlowLinkUsageCollector::notifyAndJoinWorkers()
{
    for (auto& queue : m_queues)
    {
        queue->notify_all();
    }
    for (auto& worker : m_workers)
    {
        if (worker.joinable())
        {
            worker.join();
        }
    }
    m_workers.clear();
}

void
FlowLinkUsageCollector::run(size_t numWorkers,
                             size_t queueCapacity,
                             std::promise<void> startupPromise)
{
    log_thread_ids("run");
    if (numWorkers == 0)
    {
        numWorkers = 1;
    }
    if (queueCapacity == 0)
    {
        queueCapacity = 1024;
    }

    const bool useDpdk = AppConfig::USE_DPDK;
    bool startupSignalled = false;
    try
    {
        m_queues.clear();
        m_queues.reserve(numWorkers);
        for (size_t i = 0; i < numWorkers; ++i)
        {
            m_queues.emplace_back(std::make_unique<SPSCQueue<ReceiveBatch>>(queueCapacity));
        }
        m_workerMetrics.clear();
        m_workerMetrics.reserve(numWorkers);
        for (size_t i = 0; i < numWorkers; ++i)
        {
            m_workerMetrics.emplace_back(std::make_unique<WorkerMetrics>());
        }
        m_workers.clear();
        m_workers.reserve(numWorkers);
        for (size_t i = 0; i < numWorkers; ++i)
        {
            m_workers.emplace_back([this, i] { workerLoop(i); });
        }

        SPDLOG_LOGGER_INFO(Logger::instance(),
                           "sFlow pipeline configured: backend={}, workers={}, "
                           "queue_capacity_each={}, queue_capacity_total={}",
                           useDpdk ? "dpdk" : "socket",
                           numWorkers,
                           queueCapacity,
                           numWorkers * queueCapacity);

        if (useDpdk)
        {
            initializeDpdkReceiver();
        }
        else
        {
            initializeSocketReceiver();
        }
        startupPromise.set_value();
        startupSignalled = true;

        if (useDpdk)
        {
            runDpdkReceiver(numWorkers);
        }
        else
        {
            runSocketReceiver(numWorkers);
        }
    }
    catch (...)
    {
        if (!startupSignalled)
        {
            startupPromise.set_exception(std::current_exception());
            startupSignalled = true;
        }
        else
        {
            try
            {
                throw;
            }
            catch (const std::exception& error)
            {
                SPDLOG_LOGGER_ERROR(Logger::instance(), "sFlow receiver stopped: {}", error.what());
            }
            catch (...)
            {
                SPDLOG_LOGGER_ERROR(Logger::instance(), "sFlow receiver stopped by an unknown error");
            }
        }
    }

    m_running.store(false);
    if (useDpdk)
    {
        cleanupDpdkReceiver();
    }
    else if (m_sockfd >= 0)
    {
        ::close(m_sockfd);
        m_sockfd = -1;
    }
    notifyAndJoinWorkers();
    SPDLOG_LOGGER_INFO(Logger::instance(), "sFlow receive loop exited");
}

void
FlowLinkUsageCollector::workerLoop(size_t qid)
{
    SPDLOG_LOGGER_WARN(Logger::instance(),
                       "[workerLoop] worker_id={} pid={} tid={}",
                       qid,
                       getpid_linux(),
                       gettid_linux());
    ReceiveBatch batch;
    uint64_t workerPacketCount = 0;
    const auto processBatch = [this, qid, &workerPacketCount](ReceiveBatch& receiveBatch) {
        for (uint16_t i = 0; i < receiveBatch.packetCount; ++i)
        {
            const PacketSpan& packet = receiveBatch.packets[i];
            // Sample one packet out of every 1024 per worker. Full per-packet timing would
            // materially perturb the hot path that these metrics are intended to measure.
            constexpr uint64_t HANDLER_TIMING_SAMPLE_MASK = 1023;
            const bool sampleTiming = (workerPacketCount++ & HANDLER_TIMING_SAMPLE_MASK) == 0;
            const auto startedAt = sampleTiming ? steady_clock::now() : steady_clock::time_point{};

            try
            {
                handlePacket(receiveBatch.payloads.data() + packet.offset, packet.length);
            }
            catch (const std::exception& e)
            {
                SPDLOG_LOGGER_ERROR(Logger::instance(),
                                    "worker {} handlePacket exception: {}",
                                    qid,
                                    e.what());
            }
            catch (...)
            {
                SPDLOG_LOGGER_ERROR(Logger::instance(),
                                    "worker {} handlePacket unknown exception",
                                    qid);
            }

            if (sampleTiming)
            {
                const uint64_t elapsedNanos = static_cast<uint64_t>(
                    duration_cast<nanoseconds>(steady_clock::now() - startedAt).count());
                m_handlerTimingSamples.fetch_add(1, std::memory_order_relaxed);
                m_handlerSampleNanos.fetch_add(elapsedNanos, std::memory_order_relaxed);
                updateAtomicMax(m_handlerSampleMaxNanos, elapsedNanos);
            }
            m_workerMetrics[qid]->processedPackets.fetch_add(1, std::memory_order_relaxed);
        }
    };

    while (m_running.load())
    {
        if (!m_queues[qid]->pop(batch, m_running))
        {
            break;
        }
        processBatch(batch);
    }

    // Drain remaining after stop
    while (m_queues[qid]->pop(batch, m_running))
    {
        processBatch(batch);
    }
}
void
FlowLinkUsageCollector::handleAggregatedSFlowJson(const nlohmann::json& payload)
{
    const int64_t nowSteady = utils::getCurrentTimeMillisSteadyClock();
    const int64_t nowSystem = utils::getCurrentTimeMillisSystemClock();
    const uint8_t TCP_ACK_FLAG = 0x10;
    const uint32_t PURE_ACK_SIZE_THRESHOLD = 80;

    if (payload.contains("counterMap") && payload["counterMap"].is_array())
    {
        for (const auto& sample : payload["counterMap"])
        {
            uint32_t agentIp = 0;
            const auto agentIpIt = sample.find("agent_ip");
            if (agentIpIt != sample.end())
            {
                try
                {
                    if (agentIpIt->is_string())
                    {
                        agentIp = utils::ipStringToUint32(agentIpIt->get<std::string>());
                    }
                    else
                    {
                        agentIp = htonl(agentIpIt->get<uint32_t>());
                    }
                }
                catch (const std::exception& e)
                {
                    SPDLOG_LOGGER_WARN(Logger::instance(),
                                       "Skipping JSON counter sample with invalid agent_ip: {}",
                                       e.what());
                    continue;
                }
            }

            const uint32_t interfaceIndex = sample.value("if_idx", 0U);
            const uint64_t interfaceSpeed = sample.value("if_speed", 0ULL);
            const uint64_t inputOctets = sample.value("in_octets", 0ULL);
            const uint64_t outputOctets = sample.value("out_octets", 0ULL);
            const pair<uint32_t, uint32_t> agentIpAndPort(agentIp, interfaceIndex);

            uint64_t leftIn = 0;
            uint64_t leftOut = 0;
            bool shouldUpdateTopo = false;

            {
                std::unique_lock<std::shared_mutex> lk(m_counterReportsMutex);
                auto& st = m_counterReports[agentIpAndPort];
                if (st.lastReportTimestampInMilliseconds == 0)
                {
                    // The first cumulative report only establishes a baseline.
                    st.lastReportTimestampInMilliseconds = nowSteady;
                    st.lastReceivedInputOctets = inputOctets;
                    st.lastReceivedOutputOctets = outputOctets;
                    continue;
                }

                const int64_t elapsedMs = nowSteady - st.lastReportTimestampInMilliseconds;
                if (elapsedMs <= 0)
                {
                    // Preserve the previous baseline for duplicate or out-of-order reports.
                    continue;
                }

                const bool inputCounterIsMonotonic = inputOctets >= st.lastReceivedInputOctets;
                const bool outputCounterIsMonotonic = outputOctets >= st.lastReceivedOutputOctets;

                if (inputCounterIsMonotonic && outputCounterIsMonotonic && interfaceSpeed > 0)
                {
                    const uint64_t inputOctetsDiff = inputOctets - st.lastReceivedInputOctets;
                    const uint64_t outputOctetsDiff = outputOctets - st.lastReceivedOutputOctets;

                    const auto bitsPerSecond = [elapsedMs](uint64_t octets) -> uint64_t {
                        // Avoid overflow: calculate (octets * 8000) / elapsedMs safely
                        // using double to prevent overflow with standard C++ types
                        if (octets == 0 || elapsedMs == 0)
                            return 0;
                        double rate = static_cast<double>(octets) * 8000.0 / static_cast<double>(elapsedMs);
                        return rate > static_cast<double>(UINT64_MAX) ? UINT64_MAX : static_cast<uint64_t>(rate);
                    };

                    const uint64_t avgIn = bitsPerSecond(inputOctetsDiff);
                    const uint64_t avgOut = bitsPerSecond(outputOctetsDiff);

                    leftIn = (avgIn > interfaceSpeed) ? 0 : (interfaceSpeed - avgIn);
                    leftOut = (avgOut > interfaceSpeed) ? 0 : (interfaceSpeed - avgOut);
                    shouldUpdateTopo = true;

                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "JSON left_in in SFlow Collector: {} (bps)",
                                        leftIn);
                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "JSON left_out in SFlow Collector: {} (bps)",
                                        leftOut);
                }

                // Advance after a usable interval. A decreasing counter establishes a new
                // baseline after an agent reset without producing a topology update.
                st.lastReportTimestampInMilliseconds = nowSteady;
                st.lastReceivedInputOctets = inputOctets;
                st.lastReceivedOutputOctets = outputOctets;
            }

            if (shouldUpdateTopo)
            {
                std::unique_lock<std::shared_mutex> lk(m_topologyMutex);
                m_topologyAndFlowMonitor->updateLinkInfo(agentIpAndPort,
                                                         leftIn,
                                                         leftOut,
                                                         interfaceSpeed);
            }
        }
    }

    if (payload.contains("flowMap") && payload["flowMap"].is_array())
    {
        for (const auto& flowMap : payload["flowMap"])
        {
            const uint32_t srcIp = htonl(flowMap.value("src_ip", 0U));
            const uint32_t dstIp = htonl(flowMap.value("dst_ip", 0U));
            const uint16_t srcPort = flowMap.value("src_port", 0U);
            const uint16_t dstPort = flowMap.value("dst_port", 0U);
            const uint8_t protocol = flowMap.value("protocol", 0U);
            const int64_t firstSeen = flowMap.value("start_time", 0LL);
            const int64_t lastSeen = flowMap.value("end_time", 0LL);

            if (protocol != 6 && protocol != 17 && protocol != 1)
            {
                continue;
            }

            FlowKey key = {};
            if (protocol != 1)
            {
                key = {srcIp, dstIp, srcPort, dstPort, protocol};
            }
            else
            {
                // JSON ICMP uses src_port as type and dst_port as code.
                key = {srcIp, dstIp, srcPort, dstPort, protocol};
            }

            if (!flowMap.contains("agent") || !flowMap["agent"].is_array())
            {
                continue;
            }

            for (const auto& agentData : flowMap["agent"])
            {
                const uint32_t agentIp = htonl(agentData.value("aip", 0U));
                uint32_t inputPort = agentData.value("in_if", 0U);
                uint32_t outputPort = agentData.value("out_if", 0U);
                const uint32_t frameLength = agentData.value("byte_cnt", 0U);
                const uint32_t packetCount = agentData.value("packet_cnt", 0U);
                const uint32_t samplingRate = agentData.value("sampling_rate", 1U);
                const uint8_t tcpFlag = agentData.value("tcp_flag", 0U);

                const bool isIngress = (inputPort != 0);
                const uint32_t relevantPort = isIngress ? inputPort : outputPort;
                AgentKey agentKey = {agentIp, relevantPort};

                if (m_mode == utils::MININET)
                {
                    std::unique_lock<std::shared_mutex> lk(m_counterReportsMutex);
                    m_counterReports[make_pair(agentIp, relevantPort)]
                        .inputByteCountOnALinkMultiplySampingRate +=
                        uint64_t(frameLength) * samplingRate;
                }

                const bool isAckPacket = (protocol == 6 && (tcpFlag & TCP_ACK_FLAG) != 0);
                const bool isPureAck =
                    protocol == 6 && isAckPacket && frameLength < PURE_ACK_SIZE_THRESHOLD;

                {
                    auto& shard = getFlowShard(key);
                    std::unique_lock<std::shared_mutex> lk(shard.mutex);
                    auto& info = shard.table[key];
                    if (info.startTime == 0)
                    {
                        info.startTime = (firstSeen > 0) ? firstSeen : nowSystem;
                    }else{
                        info.startTime = (min)(info.startTime, firstSeen);
                    }

                    info.endTime = (max)(info.endTime, (lastSeen > 0) ? lastSeen : nowSystem);
                    info.isAck = isAckPacket;
                    info.isPureAck = isPureAck;

                    auto& stats = info.agentFlowStats[agentKey];
                    stats.samplingRate = samplingRate;
                    if (isIngress)
                    {
                        stats.ingressByteCountCurrent += uint64_t(frameLength);
                        stats.ingresspacketCountCurrent += uint64_t(packetCount);
                    }
                    else
                    {
                        stats.egressByteCountCurrent += uint64_t(frameLength);
                        stats.egresspacketCountCurrent += uint64_t(packetCount);
                    }
                    stats.packetQueue.push({frameLength, nowSteady});
                }

                {
                    std::shared_lock<std::shared_mutex> lk(m_allPathMapMutex);
                    if (!m_allPathMap.count({key.srcIP, key.dstIP}))
                    {
                        continue;
                    }
                }

                if (isIngress)
                {
                    if (auto edgeOpt = m_topologyAndFlowMonitor->findReverseEdgeByAgentIpAndPort(
                            {agentIp, relevantPort}))
                    {
                        m_topologyAndFlowMonitor->touchEdgeFlow(edgeOpt.value(), key);
                    }
                }
                else if (auto edgeOpt =
                             m_topologyAndFlowMonitor->findEdgeByAgentIpAndPort(
                                 {agentIp, relevantPort}))
                {
                    m_topologyAndFlowMonitor->touchEdgeFlow(edgeOpt.value(), key);
                }
            }
        }
    }
}

void
FlowLinkUsageCollector::handlePacket(char* buffer, size_t len)
{
    if (buffer == nullptr)
    {
        return;
    }
    if (len > 0 && (buffer[0] == '{' || buffer[0] == '['))
    {
        try
        {
            std::string jsonStr(buffer, len);
            nlohmann::json payload = nlohmann::json::parse(jsonStr);
            handleAggregatedSFlowJson(payload);
        }
        catch (const nlohmann::json::parse_error& e)
        {
            SPDLOG_LOGGER_ERROR(Logger::instance(), "JSON parsing error: {}", e.what());
        }
        return;
    }
    if (len < 7 * 4)
    {
        return; // need at least header up to sampleCount
    }
    if ((len % 4) != 0)
    {
        return; // sFlow is 32-bit aligned
    }

    const uint32_t* data = reinterpret_cast<const uint32_t*>(buffer);

    uint32_t version = ntohl(data[0]);

    if (version != 5)
    {
        SPDLOG_LOGGER_WARN(Logger::instance(), "Unsupported SFlow Version {}", version);
        return;
    }

    uint32_t agentIp = data[2];
    uint32_t sampleCount = ntohl(data[6]);
    string agentIpStr = utils::ipToString(agentIp);

    SPDLOG_LOGGER_TRACE(Logger::instance(), "Version: {}", version);
    SPDLOG_LOGGER_TRACE(Logger::instance(), "Agent Address: {}", agentIpStr);
    SPDLOG_LOGGER_TRACE(Logger::instance(), "Sample Count: {}", sampleCount);

    uint32_t index = 7;
    for (uint32_t i = 0; i < sampleCount; i++)
    {
        uint32_t sampleType = ntohl(data[index]);
        SPDLOG_LOGGER_TRACE(Logger::instance(), "Sample Type: {}", sampleType);
        //================================================================
        // Handle Counter Samples (Brocade Type 2 and HPE Type 4)
        //================================================================
        if (sampleType == 2 || sampleType == 4)
        {
            // Brocade (2) uses a base offset of 4.
            // HPE (4) uses a base offset of 5.
            uint32_t baseOffset = (sampleType == 2) ? 4 : 5;
            const char* vendor = (sampleType == 2) ? "Brocade" : "HPE";

            SPDLOG_LOGGER_TRACE(Logger::instance(),
                                "============{} Counter Sample ==============",
                                vendor);

            uint32_t sampleLen = ntohl(data[index + 1]);

            uint64_t interfaceIndex, interfaceSpeed, inputOctets, outputOctets;

            if (sampleType == 2)
            {
                interfaceIndex = ntohl(data[index + baseOffset + 15 + 3]);

                // Combine high and low 32-bit words to form 64-bit values
                interfaceSpeed =
                    (static_cast<uint64_t>(ntohl(data[index + baseOffset + 15 + 5])) << 32) |
                    ntohl(data[index + baseOffset + 15 + 6]);
                inputOctets =
                    (static_cast<uint64_t>(ntohl(data[index + baseOffset + 15 + 9])) << 32) |
                    ntohl(data[index + baseOffset + 15 + 10]);
                outputOctets =
                    (static_cast<uint64_t>(ntohl(data[index + baseOffset + 15 + 17])) << 32) |
                    ntohl(data[index + baseOffset + 15 + 18]);
            }
            else
            {
                interfaceIndex = ntohl(data[index + baseOffset + 3]);

                // Combine high and low 32-bit words to form 64-bit values
                interfaceSpeed =
                    (static_cast<uint64_t>(ntohl(data[index + baseOffset + 5])) << 32) |
                    ntohl(data[index + baseOffset + 6]);
                inputOctets = (static_cast<uint64_t>(ntohl(data[index + baseOffset + 9])) << 32) |
                              ntohl(data[index + baseOffset + 10]);
                outputOctets = (static_cast<uint64_t>(ntohl(data[index + baseOffset + 17])) << 32) |
                               ntohl(data[index + baseOffset + 18]);
            }

            SPDLOG_LOGGER_TRACE(Logger::instance(),
                                "COUNTER SAMPLE {} from Agent {}: ifIndex={}, ifSpeed={}, "
                                "ifInOctets={}, ifOutOctets={}",
                                sampleType,
                                agentIpStr,
                                interfaceIndex,
                                interfaceSpeed,
                                inputOctets,
                                outputOctets);

            // Advance index past the current sample
            index += (sampleLen / 4 + 2);

            if (m_mode == utils::MININET)
            {
                SPDLOG_LOGGER_TRACE(Logger::instance(),
                                    "==========================================\n");
                continue;
            }

            int64_t now = utils::getCurrentTimeMillisSteadyClock();
            pair<uint32_t, uint32_t> agentIpAndPort(agentIp, interfaceIndex);

            // log time
            // utils::logCurrentTimeSystemClock();

            uint64_t leftIn = 0, leftOut = 0;
            bool shouldUpdateTopo = false;
            uint64_t ifSpeedCopy = interfaceSpeed;
            {
                std::unique_lock<std::shared_mutex> lk(m_counterReportsMutex);
                auto& st = m_counterReports[agentIpAndPort];

                int64_t interval = (now - st.lastReportTimestampInMilliseconds) / 1000;

                if (interval == 0)
                {
                    continue;
                }

                // Check if this is not the first report
                if (st.lastReportTimestampInMilliseconds != 0)
                {
                    SPDLOG_LOGGER_TRACE(
                        Logger::instance(),
                        "Agent Address: {}, Sample Len: {}, Iface Index: {}, Iface Speed: {}",
                        agentIpStr,
                        sampleLen,
                        interfaceIndex,
                        interfaceSpeed);

                    uint64_t avgIn = 0, avgOut = 0;
                    bool inNoOverflow = false, outNoOverflow = false;

                    if (inputOctets >= st.lastReceivedInputOctets)
                    {
                        uint64_t inputOctetsDiff = inputOctets - st.lastReceivedInputOctets;
                        avgIn = inputOctetsDiff * 8 / interval; // Calculate average bits per second
                        inNoOverflow = true;
                        SPDLOG_LOGGER_TRACE(Logger::instance(),
                                            "Average Link Usage (In): {}",
                                            avgIn);
                    }
                    if (outputOctets >= st.lastReceivedOutputOctets)
                    {
                        uint64_t outputOctetsDiff = outputOctets - st.lastReceivedOutputOctets;
                        avgOut =
                            outputOctetsDiff * 8 / interval; // Calculate average bits per second
                        outNoOverflow = true;
                        SPDLOG_LOGGER_TRACE(Logger::instance(),
                                            "Average Link Usage (Out): {}",
                                            avgOut);
                    }

                    leftIn = (avgIn > interfaceSpeed) ? 0 : (interfaceSpeed - avgIn);
                    leftOut = (avgOut > interfaceSpeed) ? 0 : (interfaceSpeed - avgOut);

                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "left_in in SFlow Collector: {} (bps)",
                                        leftIn);
                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "left_out in SFlow Collector: {} (bps)",
                                        leftOut);

                    shouldUpdateTopo = (inNoOverflow && outNoOverflow);
                }

                // Update state for the next calculation
                st.lastReportTimestampInMilliseconds = now;
                st.lastReceivedInputOctets = inputOctets;
                st.lastReceivedOutputOctets = outputOctets;
            }

            if (shouldUpdateTopo)
            {
                std::unique_lock<std::shared_mutex> lk(m_topologyMutex);
                m_topologyAndFlowMonitor->updateLinkInfo(agentIpAndPort,
                                                         leftIn,
                                                         leftOut,
                                                         ifSpeedCopy);
            }

            SPDLOG_LOGGER_TRACE(Logger::instance(), "==========================================\n");
        }
        //================================================================
        // Handle Flow Samples (Brocade Type 1 and HPE Type 3)
        //================================================================
        else if (sampleType == 1 || sampleType == 3)
        {
            uint32_t sampleLen = ntohl(data[index + 1]);

            // 1. Extract flow data. Offsets differ by vendor.
            uint32_t inputPort, outputPort, frameLength;
            uint8_t protocol;
            uint32_t srcIp, dstIp;
            uint16_t srcPort, dstPort, icmpType, icmpCode;
            uint32_t flowDataLength = 0;
            uint32_t samplingRate = ntohl(data[index + 4]);

            uint16_t etherType = 0;
            uint16_t frag;
            uint16_t fragOff;
            bool mf;
            bool df;

            bool isAckPacket = false;
            const uint8_t TCP_ACK_FLAG = 0x10;

            if (sampleType == 1)
            { // Brocade
                samplingRate = ntohl(data[index + 4]);
                inputPort = ntohl(data[index + 7]);
                outputPort = 0;
                if (m_mode == utils::MININET)
                {
                    flowDataLength = ntohl(data[index + 11]);
                    SPDLOG_LOGGER_TRACE(Logger::instance(), "flowDataLength: {}", flowDataLength);
                    index += flowDataLength / 4 + 2;
                }
                frameLength = ntohl(data[index + 13]);

                etherType = ntohl(data[index + 19]) >> 16 & 0xFFFF;

                SPDLOG_LOGGER_TRACE(Logger::instance(), "etherType = 0x{:04x}", etherType);
                if (etherType != 0x0800)
                {
                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "Not IPv4 packet, etherType {}",
                                        etherType);
                    if (m_mode == utils::MININET)
                    {
                        index += (sampleLen / 4 + 2 - (flowDataLength / 4 + 2));
                    }
                    else
                    {
                        index += (sampleLen / 4 + 2);
                    }
                    continue;
                }

                uint32_t w21 = ntohl(data[index + 21]);

                // bytes 6..7 of IPv4 header (flags+fragment offset)
                frag = (w21 >> 16) & 0xFFFF;

                mf = (frag & 0x2000) != 0; // More fragments
                df = (frag & 0x4000) != 0; // Don't fragment
                fragOff = frag & 0x1FFF;   // in 8-byte units

                SPDLOG_LOGGER_TRACE(Logger::instance(),
                                    "ntohl(data[index + 21]) {}",
                                    ntohl(data[index + 21]));
                protocol = ntohl(data[index + 21]) & 0xFF;
                srcIp = ipFromFrontBack(ntohl(data[index + 22]), ntohl(data[index + 23]));
                dstIp = ipFromFrontBack(ntohl(data[index + 23]), ntohl(data[index + 24]));
                if (protocol != 1)
                {
                    srcPort = ntohl(data[index + 24]) & 0xFFFF;
                    dstPort = (ntohl(data[index + 25]) >> 16) & 0xFFFF;
                    if (protocol == 6)
                    {
                        uint8_t tcpFlags = (ntohl(data[index + 28]) >> 8) & 0xFF;

                        if (tcpFlags & TCP_ACK_FLAG)
                        {
                            isAckPacket = true;
                        }
                    }
                }
                else
                {
                    icmpType = (ntohl(data[index + 24]) >> 8) & 0xFF;
                    icmpCode = ntohl(data[index + 24]) & 0xF;
                }
            }
            else
            { // HPE (sampleType == 3)
                samplingRate = ntohl(data[index + 5]);
                inputPort = ntohl(data[index + 9]);
                outputPort = ntohl(data[index + 11]);
                frameLength = ntohl(data[index + 12 + 4]);

                etherType = ntohl(data[index + 12 + 6 + 5]) >> 16 & 0xFFFF;

                SPDLOG_LOGGER_TRACE(Logger::instance(), "etherType = 0x{:04x}", etherType);
                if (etherType != 0x0800)
                {
                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "Not IPv4 packet, etherType {}",
                                        etherType);
                    if (m_mode == utils::MININET)
                    {
                        index += (sampleLen / 4 + 2 - (flowDataLength / 4 + 2));
                    }
                    else
                    {
                        index += (sampleLen / 4 + 2);
                    }
                    continue;
                }

                uint32_t w25 = ntohl(data[index + 25]);
                frag = (w25 >> 16) & 0xFFFF;

                mf = (frag & 0x2000) != 0;
                df = (frag & 0x4000) != 0;
                fragOff = frag & 0x1FFF; // in 8-byte units

                protocol = ntohl(data[index + 12 + 6 + 7]) & 0xFF;
                srcIp = ipFromFrontBack(ntohl(data[index + 12 + 6 + 7 + 1]),
                                        ntohl(data[index + 12 + 6 + 7 + 2]));
                dstIp = ipFromFrontBack(ntohl(data[index + 12 + 6 + 7 + 2]),
                                        ntohl(data[index + 12 + 6 + 7 + 3]));
                if (protocol != 1)
                {
                    srcPort = ntohl(data[index + 12 + 6 + 7 + 3]) & 0xFFFF;
                    dstPort = (ntohl(data[index + 12 + 6 + 7 + 4]) >> 16) & 0xFFFF;
                    if (protocol == 6) // It's a TCP packet
                    {
                        uint8_t tcpFlags = (ntohl(data[index + 32]) >> 8) & 0xFF;

                        if (tcpFlags & TCP_ACK_FLAG)
                        {
                            isAckPacket = true;
                        }
                    }
                }
                else
                {
                    icmpType = ntohl(data[index + 28] >> 8) & 0xFF;
                    icmpCode = ntohl(data[index + 28]) & 0xF;
                }
            }

            if (m_mode == utils::TESTBED)
            {
                SPDLOG_LOGGER_TRACE(
                    Logger::instance(),
                    "FLOW SAMPLE from Agent {}: {} -> {} (Proto: {}, Len: {}, Input "
                    "port: {}, Ouput port: {} ICMP type {} ICMP code {}, Sampling rate {})",
                    agentIpStr,
                    utils::ipToString(srcIp),
                    utils::ipToString(dstIp),
                    protocol,
                    frameLength,
                    inputPort,
                    outputPort,
                    icmpType,
                    icmpCode,
                    samplingRate);
            }

            // check whether it is pure ack
            bool isPureAck = false;
            if (protocol == 6) // Check if it's a TCP packet first
            {
                const uint32_t PURE_ACK_SIZE_THRESHOLD = 80; // Your proposed threshold

                // isAckPacket should be true if the ACK flag is set
                if (isAckPacket && frameLength < PURE_ACK_SIZE_THRESHOLD)
                {
                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "Pure ACK packet (size: {} bytes)",
                                        frameLength);
                    isPureAck = true;
                }
            }

            // 2. Process the extracted data using common logic.
            if (protocol == 6 || protocol == 17 || protocol == 1) // TCP, UDP, or ICMP
            {
                if (m_mode == utils::MININET)
                {
                    inputPort = m_ifIndexToOfportMap[inputPort];
                    outputPort = m_ifIndexToOfportMap[outputPort];
                    SPDLOG_LOGGER_TRACE(
                        Logger::instance(),
                        "FLOW SAMPLE in Mininet from Agent {}: {} -> {} (Proto: {}, Len: {}, Input "
                        "port: {}, Ouput port: {}, frag: {:#06x})",
                        agentIpStr,
                        utils::ipToString(srcIp),
                        utils::ipToString(dstIp),
                        protocol,
                        frameLength,
                        inputPort,
                        outputPort,
                        static_cast<uint32_t>(frag));
                }

                bool isIngress = (inputPort != 0); // Simple direction check
                uint32_t relevantPort = isIngress ? inputPort : outputPort;

                SPDLOG_LOGGER_TRACE(Logger::instance(),
                                    "Flow Sample Recieve Src Ip {}, Dst Ip {}, Src port {}, Dst "
                                    "port {}, Protocol {}, frag {:#06x}",
                                    utils::ipToString(srcIp),
                                    utils::ipToString(dstIp),
                                    srcPort,
                                    dstPort,
                                    protocol,
                                    static_cast<uint32_t>(frag));

                // Drop non-first fragments (they don't have UDP/TCP ports)
                if (fragOff != 0)
                {
                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "Drop non-first fragment: frag={:#06x} off={} mf={} df={}",
                                        frag,
                                        fragOff,
                                        mf,
                                        df);
                    continue;
                }

                FlowKey key = {};
                if (protocol != 1)
                {
                    key = {srcIp, dstIp, srcPort, dstPort, protocol};
                }
                else
                {
                    key = {srcIp, dstIp, icmpType, icmpCode, protocol};
                }

                AgentKey agentKey = {agentIp, relevantPort};

                if (m_mode == utils::MININET)
                {
                    std::unique_lock<std::shared_mutex> lk(m_counterReportsMutex);
                    m_counterReports[make_pair(agentIp, relevantPort)]
                        .inputByteCountOnALinkMultiplySampingRate +=
                        uint64_t(frameLength) * samplingRate;
                }

                {
                    auto& shard = getFlowShard(key);
                    std::unique_lock<std::shared_mutex> lk(shard.mutex);

                    auto it = shard.table.find(key);
                    if (it != shard.table.end()) // Existing flow
                    {
                        auto& info = it->second;

                        // Find flow stasts on an agent
                        info.isPureAck = isPureAck;
                        info.isAck = isAckPacket;

                        SPDLOG_LOGGER_TRACE(Logger::instance(),
                                            "Ack?{} PureAck?{} ",
                                            info.isAck,
                                            info.isPureAck);

                        auto& stats = info.agentFlowStats[agentKey];
                        stats.samplingRate = samplingRate;

                        if (isIngress)
                        {
                            stats.ingressByteCountCurrent += uint64_t(frameLength);
                            stats.ingresspacketCountCurrent += 1;
                        }
                        else
                        {
                            stats.egressByteCountCurrent += uint64_t(frameLength);
                            stats.egresspacketCountCurrent += 1;
                        }

                        // log time
                        // utils::logCurrentTimeSystemClock();

                        stats.packetQueue.push(
                            {frameLength, utils::getCurrentTimeMillisSteadyClock()});
                        info.endTime = utils::getCurrentTimeMillisSystemClock();
                    }
                    else // New flow
                    {
                        auto [newIt, inserted] = shard.table.emplace(key, FlowInfo{});
                        auto& info = newIt->second;

                        info.startTime = utils::getCurrentTimeMillisSystemClock();
                        info.endTime = info.startTime;
                        info.isPureAck = isPureAck;
                        info.isAck = isAckPacket;

                        // Initialize stats for the new flow
                        auto& stats = info.agentFlowStats[agentKey];
                        stats.samplingRate = samplingRate;

                        if (isIngress)
                        {
                            stats.ingressByteCountCurrent = uint64_t(frameLength);
                            stats.egressByteCountCurrent = 0;
                            stats.ingresspacketCountCurrent = 1;
                            stats.egresspacketCountCurrent = 0;
                        }
                        else
                        {
                            stats.egressByteCountCurrent = uint64_t(frameLength);
                            stats.ingressByteCountCurrent = 0;
                            stats.egresspacketCountCurrent = 1;
                            stats.ingresspacketCountCurrent = 0;
                        }
                        stats.packetQueue.push(
                            {frameLength, utils::getCurrentTimeMillisSteadyClock()});
                    }
                }

                // 2. Update the network map
                // TODO
                // if (m_allPathMap.count({key.srcIP, key.dstIP}))
                // {
                //     if (isIngress)
                //     {
                //         if (auto edgeOpt =
                //                 m_topologyAndFlowMonitor->findReverseEdgeByAgentIpAndPort(
                //                     {agentIp, relevantPort}))
                //         {
                //             m_topologyAndFlowMonitor->touchEdgeFlow(edgeOpt.value(), key);
                //         }
                //     }
                //     else
                //     { // Egress flow
                //         // Finds the link connected to the output port
                //         if (auto edgeOpt = m_topologyAndFlowMonitor->findEdgeByAgentIpAndPort(
                //                 {agentIp, relevantPort}))
                //         {
                //             m_topologyAndFlowMonitor->touchEdgeFlow(edgeOpt.value(), key);
                //         }
                //     }
                // }
            }
            // Adjust offset index for MININET
            if (m_mode == utils::MININET)
            {
                index += (sampleLen / 4 + 2 - (flowDataLength / 4 + 2));
            }
            else
            {
                index += (sampleLen / 4 + 2);
            }

            addresedSampleNum++;
        }
        //================================================================
        // Handle Custom Flow Sample (sampleType == 5)
        //================================================================
        else if (sampleType == 5)
        {
            uint8_t* ptr = reinterpret_cast<uint8_t*>(buffer) + index * 4;

            uint32_t sampleLen = ntohl(*(uint32_t*)(ptr + 4));

            uint16_t inputPort = ntohs(*(uint16_t*)(ptr + 8));
            uint16_t outputPort = ntohs(*(uint16_t*)(ptr + 10));

            uint32_t samplingRate = ntohl(*(uint32_t*)(ptr + 12));

            uint32_t etherType = ntohl(*(uint32_t*)(ptr + 16)) & 0xFFFF;

            uint16_t frameLength = ntohs(*(uint16_t*)(ptr + 20));
            uint16_t protocol = ntohs(*(uint16_t*)(ptr + 22));

            uint32_t srcIp = (*(uint32_t*)(ptr + 24));
            uint32_t dstIp = (*(uint32_t*)(ptr + 28));

            uint16_t frag = ntohs(*(uint16_t*)(ptr + 32));
            uint16_t tcpFlag = ntohs(*(uint16_t*)(ptr + 34));

            uint16_t srcPort = ntohs(*(uint16_t*)(ptr + 36));
            uint16_t dstPort = ntohs(*(uint16_t*)(ptr + 38));

            uint16_t fragOff = frag & 0x1FFF;

            SPDLOG_LOGGER_TRACE(Logger::instance(),
                                "Custom Sample5: sampleLen={} index={}",
                                sampleLen,
                                index);

            SPDLOG_LOGGER_TRACE(Logger::instance(),
                                "Ports: input={} output={}",
                                inputPort,
                                outputPort);

            SPDLOG_LOGGER_TRACE(Logger::instance(), "samplingRate={}", samplingRate);

            SPDLOG_LOGGER_TRACE(Logger::instance(), "etherType=0x{:04x}", etherType);

            SPDLOG_LOGGER_TRACE(Logger::instance(),
                                "frameLength={} protocol={}",
                                frameLength,
                                protocol);

            SPDLOG_LOGGER_TRACE(Logger::instance(),
                                "srcIp={} dstIp={}",
                                utils::ipToString(srcIp),
                                utils::ipToString(dstIp));

            SPDLOG_LOGGER_TRACE(Logger::instance(), "srcPort={} dstPort={}", srcPort, dstPort);

            SPDLOG_LOGGER_TRACE(Logger::instance(),
                                "frag=0x{:04x} fragOff={} tcpFlag=0x{:02x}",
                                frag,
                                fragOff,
                                tcpFlag);

            if (etherType != 0x0800)
            {
                SPDLOG_LOGGER_WARN(Logger::instance(), "Non IPv4 packet");
            }

            bool isAckPacket = false;

            if (protocol == 6 && (tcpFlag & 0x10))
            {
                isAckPacket = true;
            }

            bool isPureAck = false;

            if (protocol == 6 && isAckPacket && frameLength < 80)
            {
                isPureAck = true;
            }

            bool isIngress = (inputPort != 0);
            uint32_t relevantPort = isIngress ? inputPort : outputPort;

            FlowKey key;

            if (protocol != 1)
            {
                key = {srcIp, dstIp, srcPort, dstPort, static_cast<uint8_t>(protocol)};
            }
            else
            {
                key = {srcIp, dstIp, srcPort, dstPort, static_cast<uint8_t>(protocol)};
            }

            AgentKey agentKey = {agentIp, relevantPort};

            auto& shard = getFlowShard(key);
            std::unique_lock<std::shared_mutex> lk(shard.mutex);

            auto [it, inserted] = shard.table.try_emplace(key, FlowInfo{});
            auto& info = it->second;

            if (inserted)
            {
                info.startTime = utils::getCurrentTimeMillisSystemClock();
            }

            info.isAck = isAckPacket;
            info.isPureAck = isPureAck;

            auto& stats = info.agentFlowStats[agentKey];
            stats.samplingRate = samplingRate;

            if (isIngress)
            {
                stats.ingressByteCountCurrent += frameLength;
                stats.ingresspacketCountCurrent++;
            }
            else
            {
                stats.egressByteCountCurrent += frameLength;
                stats.egresspacketCountCurrent++;
            }

            // TODO
            // stats.packetQueue.push({frameLength, utils::getCurrentTimeMillisSteadyClock()});

            info.endTime = utils::getCurrentTimeMillisSystemClock();

            index += (sampleLen / 4);
        }
        //================================================================
        // Handle Unknown Sample Types
        //================================================================
        else
        {
            SPDLOG_LOGGER_ERROR(Logger::instance(), "Unknown sampleType {}", sampleType);
            // Safely advance index to avoid an infinite loop if sampleLen is available
            uint32_t sampleLen = ntohl(data[index + 1]);
            if (sampleLen > 0)
            {
                index += (sampleLen / 4 + 2);
            }
            else
            {
                // Can't determine length, break to avoid getting stuck
                break;
            }
        }
    }
}

void
FlowLinkUsageCollector::calAvgFlowSendingRatesPeriodically()
{
    log_thread_ids("calAvgFlowSendingRatesPeriodically");

    auto intervalStartedAt = steady_clock::now();
    const auto getProcessedPacketCount = [this]() {
        uint64_t total = 0;
        for (const auto& metrics : m_workerMetrics)
        {
            total += metrics->processedPackets.load(std::memory_order_relaxed);
        }
        return total;
    };
    uint64_t previousReceived = receivedPacketNumFromSocket.load(std::memory_order_relaxed);
    uint64_t previousReceivedBytes = m_receivedPayloadBytes.load(std::memory_order_relaxed);
    uint64_t previousEnqueued = m_enqueuedPackets.load(std::memory_order_relaxed);
    uint64_t previousEnqueuedBatches = m_enqueuedBatches.load(std::memory_order_relaxed);
    uint64_t previousProcessed = getProcessedPacketCount();
    uint64_t previousAppDrops = droppedPackets.load(std::memory_order_relaxed);
    uint64_t previousIngressDrops = m_sockOvflDrops.load(std::memory_order_relaxed);
    uint64_t previousSocketCalls = m_socketReceiveCalls.load(std::memory_order_relaxed);
    uint64_t previousFullBatches = m_socketFullBatches.load(std::memory_order_relaxed);
    uint64_t previousDpdkBursts = m_dpdkReceiveBursts.load(std::memory_order_relaxed);
    uint64_t previousDpdkPackets = m_dpdkReceivedPackets.load(std::memory_order_relaxed);
    uint64_t previousDpdkFullBursts = m_dpdkFullBursts.load(std::memory_order_relaxed);
    uint64_t previousHandlerSamples = m_handlerTimingSamples.load(std::memory_order_relaxed);
    uint64_t previousHandlerNanos = m_handlerSampleNanos.load(std::memory_order_relaxed);
    uint64_t previousPurgePasses = m_purgePasses.load(std::memory_order_acquire);
    uint64_t previousPurgeScanned = m_purgeScannedFlows.load(std::memory_order_relaxed);
    uint64_t previousPurgedFlows = m_purgedFlows.load(std::memory_order_relaxed);
    uint64_t previousPurgeNanos = m_purgePassNanos.load(std::memory_order_relaxed);

    while (m_running.load())
    {
        this_thread::sleep_for(chrono::seconds(1));
        const auto maintenanceStartedAt = steady_clock::now();
        const double intervalSeconds = std::max(
            duration<double>(maintenanceStartedAt - intervalStartedAt).count(), 0.001);
        const uint64_t intervalMillis = static_cast<uint64_t>(intervalSeconds * 1000.0);
        intervalStartedAt = maintenanceStartedAt;
        size_t activeFlowCount = 0;
        size_t agentEntryCount = 0;

        for (auto& shard : m_flowInfoTableShards)
        {
            std::unique_lock<std::shared_mutex> lk(shard.mutex);

            for (auto& [flowKey, info] : shard.table)
            {
                ++activeFlowCount;
                agentEntryCount += info.agentFlowStats.size();
                uint64_t avgFlowSendingRateTemp = 0;
                uint64_t avgPacketSendingRateTemp = 0;
                int hopsCounter = 0;

                // --- calculate average cumulative byte count across non-zero hops ---
                uint64_t cumulativeByteCountSumNonZero = 0;
                int nonZeroCumulativeHopCount = 0;

                for (auto& [agentKey, stats] : info.agentFlowStats)
                {
                    // --- 1. CALCULATE ALL RATES FOR THE CURRENT INTERVAL ---

                    uint32_t currentSamplingRate =
                        (stats.samplingRate > 0) ? stats.samplingRate : 1;

                    // Calculate byte rate
                    uint64_t byte_count_current =
                        stats.ingressByteCountCurrent + stats.egressByteCountCurrent;
                    uint64_t byte_count_previous =
                        stats.ingressByteCountPrevious + stats.egressByteCountPrevious;
                    stats.avgByteRateInBps =
                        (byte_count_current - byte_count_previous) * 8 * currentSamplingRate;

                    SPDLOG_LOGGER_TRACE(Logger::instance(),
                                        "Agent {}:{} Current ingress byte counter: {},Current "
                                        "egress byte counter: {} stats.avgByteRateInBps {}",
                                        utils::ipToString(agentKey.agentIP),
                                        agentKey.interfacePort,
                                        stats.ingressByteCountCurrent,
                                        stats.egressByteCountCurrent,
                                        stats.avgByteRateInBps);

                    // Calculate packet rate
                    uint64_t packetCountCurrent =
                        stats.ingresspacketCountCurrent + stats.egresspacketCountCurrent;
                    uint64_t packetCountPrevious =
                        stats.ingresspacketCountPrevious + stats.egresspacketCountPrevious;
                    stats.avgPacketRate =
                        (packetCountCurrent - packetCountPrevious) * currentSamplingRate;

                    // --- 2. AGGREGATE THE RESULTS  ---

                    avgFlowSendingRateTemp += stats.avgByteRateInBps;
                    avgPacketSendingRateTemp += stats.avgPacketRate;

                    if (stats.avgByteRateInBps != 0)
                    {
                        hopsCounter++;
                    }

                    // --- AGGREGATE CUMULATIVE BYTE COUNTS ON NON-ZERO HOPS ---
                    if (byte_count_current != 0)
                    {
                        cumulativeByteCountSumNonZero += (byte_count_current * currentSamplingRate);
                        nonZeroCumulativeHopCount++;
                    }

                    // --- 3. UPDATE STATE FOR THE *NEXT* INTERVAL ---
                    // All state updates are done together at the end.

                    stats.ingressByteCountPrevious = stats.ingressByteCountCurrent;
                    stats.egressByteCountPrevious = stats.egressByteCountCurrent;
                    stats.ingresspacketCountPrevious = stats.ingresspacketCountCurrent;
                    stats.egresspacketCountPrevious = stats.egresspacketCountCurrent;
                }

                // --- STORE AVERAGE CUMULATIVE BYTE COUNT ACROSS NON-ZERO HOPS ---
                if (nonZeroCumulativeHopCount > 0)
                {
                    info.avgNonZeroHopCumulativeByteCount =
                        cumulativeByteCountSumNonZero / nonZeroCumulativeHopCount;
                }
                else
                {
                    info.avgNonZeroHopCumulativeByteCount = 0;
                }

                if (hopsCounter == 0)
                {
                    // No active hop in this interval, so explicitly clear periodic rates.
                    info.estimatedFlowSendingRatePeriodically = 0;
                    info.estimatedPacketSendingRatePeriodically = 0;
                    continue;
                }

                SPDLOG_LOGGER_TRACE(Logger::instance(), "Hops counter: {}", hopsCounter);

                uint64_t estimatedFlowSendingRatePeriodically =
                    avgFlowSendingRateTemp / hopsCounter;
                info.estimatedFlowSendingRatePeriodically = estimatedFlowSendingRatePeriodically;

                if (estimatedFlowSendingRatePeriodically >= MICE_FLOW_UNDER_THRESHOLD)
                {
                    info.isElephantFlowPeriodically = true;
                }
                // else
                // {
                //     info.isElephantFlowPeriodically = false;
                // }

                uint64_t estimatedPacketSendingRatePeriodically =
                    avgPacketSendingRateTemp / hopsCounter;
                info.estimatedPacketSendingRatePeriodically =
                    estimatedPacketSendingRatePeriodically;

                SPDLOG_LOGGER_TRACE(Logger::instance(),
                                    "FlowKey: {} -> {}",
                                    utils::ipToString(flowKey.srcIP),
                                    utils::ipToString(flowKey.dstIP));
                SPDLOG_LOGGER_TRACE(Logger::instance(),
                                    "Estimated flow sending rate (Periodically): {}",
                                    estimatedFlowSendingRatePeriodically);
                SPDLOG_LOGGER_TRACE(Logger::instance(),
                                    "Average cumulative byte count across non-zero hops: {}",
                                    info.avgNonZeroHopCumulativeByteCount);
            }
        }

        // Estimate left link bandwidth using flow sample
        if (m_mode == utils::MININET)
        {
            std::unique_lock<std::shared_mutex> lk(m_counterReportsMutex);
            for (auto& [key, value] : m_counterReports)
            {
                uint32_t agentIp = key.first;
                uint32_t inputPort = key.second;
                const CounterInfo& counter = value;

                SPDLOG_LOGGER_TRACE(Logger::instance(),
                                    "Agent IP: {}, Input Port: {}, Bytes: {}",
                                    utils::ipToString(agentIp),
                                    inputPort,
                                    counter.inputByteCountOnALinkMultiplySampingRate);

                // Store to graph
                auto agentKeyOtherSideOpt =
                    m_topologyAndFlowMonitor->getAgentKeyFromTheOtherSide(key);
                if (!agentKeyOtherSideOpt.has_value())
                {
                    SPDLOG_LOGGER_WARN(Logger::instance(), "Other Side Agent Miss");
                    continue;
                }
                m_topologyAndFlowMonitor->updateLinkInfoLeftLinkBandwidth(
                    agentKeyOtherSideOpt.value(),
                    counter.inputByteCountOnALinkMultiplySampingRate * 8);
                value.inputByteCountOnALinkMultiplySampingRate = 0;
            }
        }

        size_t totalQueueDepth = 0;
        size_t maximumQueueDepth = 0;
        for (auto& queue : m_queues)
        {
            const size_t queueDepth = queue->size();
            totalQueueDepth += queueDepth;
            maximumQueueDepth = std::max(maximumQueueDepth, queueDepth);
        }

        const uint64_t received = receivedPacketNumFromSocket.load(std::memory_order_relaxed);
        const uint64_t receivedBytes = m_receivedPayloadBytes.load(std::memory_order_relaxed);
        const uint64_t enqueued = m_enqueuedPackets.load(std::memory_order_relaxed);
        const uint64_t enqueuedBatches = m_enqueuedBatches.load(std::memory_order_relaxed);
        const uint64_t processed = getProcessedPacketCount();
        const uint64_t appDrops = droppedPackets.load(std::memory_order_relaxed);
        const uint64_t ingressDrops = m_sockOvflDrops.load(std::memory_order_relaxed);
        const uint64_t socketCalls = m_socketReceiveCalls.load(std::memory_order_relaxed);
        const uint64_t fullBatches = m_socketFullBatches.load(std::memory_order_relaxed);
        const uint64_t dpdkBursts = m_dpdkReceiveBursts.load(std::memory_order_relaxed);
        const uint64_t dpdkPackets = m_dpdkReceivedPackets.load(std::memory_order_relaxed);
        const uint64_t dpdkFullBursts = m_dpdkFullBursts.load(std::memory_order_relaxed);
        const uint64_t handlerSamples = m_handlerTimingSamples.load(std::memory_order_relaxed);
        const uint64_t handlerNanos = m_handlerSampleNanos.load(std::memory_order_relaxed);
        const uint64_t handlerMaxNanos =
            m_handlerSampleMaxNanos.exchange(0, std::memory_order_relaxed);
        const uint64_t purgePasses = m_purgePasses.load(std::memory_order_acquire);
        const uint64_t purgeScanned = m_purgeScannedFlows.load(std::memory_order_relaxed);
        const uint64_t purgedFlows = m_purgedFlows.load(std::memory_order_relaxed);
        const uint64_t purgeNanos = m_purgePassNanos.load(std::memory_order_relaxed);
        const uint64_t purgeMaxNanos =
            m_purgePassMaxNanos.exchange(0, std::memory_order_relaxed);

        const uint64_t receivedDelta = received - previousReceived;
        const uint64_t receivedBytesDelta = receivedBytes - previousReceivedBytes;
        const uint64_t enqueuedDelta = enqueued - previousEnqueued;
        const uint64_t enqueuedBatchDelta = enqueuedBatches - previousEnqueuedBatches;
        const uint64_t processedDelta = processed - previousProcessed;
        const uint64_t appDropDelta = appDrops - previousAppDrops;
        const uint64_t ingressDropDelta =
            ingressDrops >= previousIngressDrops ? ingressDrops - previousIngressDrops : 0;
        const uint64_t socketCallDelta = socketCalls - previousSocketCalls;
        const uint64_t fullBatchDelta = fullBatches - previousFullBatches;
        const uint64_t dpdkBurstDelta = dpdkBursts - previousDpdkBursts;
        const uint64_t dpdkPacketDelta = dpdkPackets - previousDpdkPackets;
        const uint64_t dpdkFullBurstDelta = dpdkFullBursts - previousDpdkFullBursts;
        const uint64_t handlerSampleDelta = handlerSamples - previousHandlerSamples;
        const uint64_t handlerNanosDelta = handlerNanos - previousHandlerNanos;
        const uint64_t purgePassDelta = purgePasses - previousPurgePasses;
        const uint64_t purgeScannedDelta = purgeScanned - previousPurgeScanned;
        const uint64_t purgedFlowDelta = purgedFlows - previousPurgedFlows;
        const uint64_t purgeNanosDelta = purgeNanos - previousPurgeNanos;

        const double workerBatchAverage =
            enqueuedBatchDelta == 0
                ? 0.0
                : static_cast<double>(enqueuedDelta) / enqueuedBatchDelta;
        const double socketBatchAverage =
            socketCallDelta == 0 ? 0.0 : static_cast<double>(receivedDelta) / socketCallDelta;
        const double socketFullBatchPercent =
            socketCallDelta == 0 ? 0.0
                                 : static_cast<double>(fullBatchDelta) * 100.0 / socketCallDelta;
        const double dpdkBatchAverage =
            dpdkBurstDelta == 0 ? 0.0 : static_cast<double>(dpdkPacketDelta) / dpdkBurstDelta;
        const double dpdkFullBurstPercent =
            dpdkBurstDelta == 0
                ? 0.0
                : static_cast<double>(dpdkFullBurstDelta) * 100.0 / dpdkBurstDelta;
        const double handlerAverageMicros =
            handlerSampleDelta == 0
                ? 0.0
                : static_cast<double>(handlerNanosDelta) / handlerSampleDelta / 1000.0;
        const double handlerMaximumMicros = static_cast<double>(handlerMaxNanos) / 1000.0;
        const double purgeAverageMicros =
            purgePassDelta == 0
                ? 0.0
                : static_cast<double>(purgeNanosDelta) / purgePassDelta / 1000.0;
        const double purgeMaximumMicros = static_cast<double>(purgeMaxNanos) / 1000.0;
        const uint64_t maintenanceMicros = static_cast<uint64_t>(
            duration_cast<microseconds>(steady_clock::now() - maintenanceStartedAt).count());

        SPDLOG_LOGGER_WARN(
            Logger::instance(),
            "sflow_metrics interval_ms={}, rx_total={}, rx_pps={:.1f}, rx_mbps={:.3f}, "
            "enqueued_pps={:.1f}, worker_pps={:.1f}, app_drop_total={}, app_drop_delta={}, "
            "addressed_total={}, ingress_drop_total={}, ingress_drop_delta={}, "
            "queue_depth_total={}, queue_depth_max={}, enqueued_batches_delta={}, "
            "worker_batch_avg={:.2f}, socket_calls_delta={}, batch_avg={:.2f}, "
            "full_batch_pct={:.1f}, dpdk_bursts_delta={}, dpdk_rx_packets_delta={}, "
            "dpdk_rx_batch_avg={:.2f}, dpdk_full_burst_pct={:.1f}, active_flows={}, "
            "agent_entries={}, handler_samples={}, "
            "handler_avg_us={:.1f}, handler_max_us={:.1f}, maintenance_us={}, purge_passes={}, "
            "purge_scanned={}, purge_removed={}, purge_avg_us={:.1f}, purge_max_us={:.1f}",
            intervalMillis,
            received,
            static_cast<double>(receivedDelta) / intervalSeconds,
            static_cast<double>(receivedBytesDelta) * 8.0 / 1'000'000.0 / intervalSeconds,
            static_cast<double>(enqueuedDelta) / intervalSeconds,
            static_cast<double>(processedDelta) / intervalSeconds,
            appDrops,
            appDropDelta,
            addresedSampleNum.load(std::memory_order_relaxed),
            ingressDrops,
            ingressDropDelta,
            totalQueueDepth,
            maximumQueueDepth,
            enqueuedBatchDelta,
            workerBatchAverage,
            socketCallDelta,
            socketBatchAverage,
            socketFullBatchPercent,
            dpdkBurstDelta,
            dpdkPacketDelta,
            dpdkBatchAverage,
            dpdkFullBurstPercent,
            activeFlowCount,
            agentEntryCount,
            handlerSampleDelta,
            handlerAverageMicros,
            handlerMaximumMicros,
            maintenanceMicros,
            purgePassDelta,
            purgeScannedDelta,
            purgedFlowDelta,
            purgeAverageMicros,
            purgeMaximumMicros);

        previousReceived = received;
        previousReceivedBytes = receivedBytes;
        previousEnqueued = enqueued;
        previousEnqueuedBatches = enqueuedBatches;
        previousProcessed = processed;
        previousAppDrops = appDrops;
        previousIngressDrops = ingressDrops;
        previousSocketCalls = socketCalls;
        previousFullBatches = fullBatches;
        previousDpdkBursts = dpdkBursts;
        previousDpdkPackets = dpdkPackets;
        previousDpdkFullBursts = dpdkFullBursts;
        previousHandlerSamples = handlerSamples;
        previousHandlerNanos = handlerNanos;
        previousPurgePasses = purgePasses;
        previousPurgeScanned = purgeScanned;
        previousPurgedFlows = purgedFlows;
        previousPurgeNanos = purgeNanos;
    }
    SPDLOG_LOGGER_INFO(Logger::instance(), "Exiting Loop of calAvgFlowSendingRatesPeriodically");
}

void
FlowLinkUsageCollector::calAvgFlowSendingRatesImmediately()
{
    for (auto& shard : m_flowInfoTableShards)
    {
        std::unique_lock<std::shared_mutex> lk(shard.mutex);

        for (auto& [flowKey, info] : shard.table)
        {
            uint64_t accumulatedEstimatedBytes = 0;
            uint64_t accumulatedEstimatedPackets = 0;

            int hopsCounter = 0;

            for (auto& [link_key, stats] : info.agentFlowStats)
            {
                AutoRefreshQueue& packetQueueTemp = stats.packetQueue;
                uint32_t currentSamplingRate = (stats.samplingRate > 0) ? stats.samplingRate : 1;
                if (packetQueueTemp.size())
                {
                    hopsCounter++;

                    uint64_t estimatedBytes =
                        static_cast<uint64_t>(packetQueueTemp.getSum()) * currentSamplingRate;
                    uint64_t estimatedPackets =
                        static_cast<uint64_t>(packetQueueTemp.size()) * currentSamplingRate;

                    accumulatedEstimatedBytes += estimatedBytes;
                    accumulatedEstimatedPackets += estimatedPackets;
                    SPDLOG_LOGGER_TRACE(
                        Logger::instance(),
                        "accumulatedEstimatedBytes {}, accumulatedEstimatedPackets {}",
                        accumulatedEstimatedBytes,
                        accumulatedEstimatedPackets);
                }
            }

            SPDLOG_LOGGER_TRACE(Logger::instance(), "Hops Counter: {}", hopsCounter);

            if (hopsCounter == 0)
            {
                // No activity, so clear the rates and continue
                info.estimatedFlowSendingRateImmediately = 0;
                info.estimatedPacketSendingRateImmediately = 0;
                info.isElephantFlowImmediately = false;
                continue;
            }

            info.estimatedFlowSendingRateImmediately = accumulatedEstimatedBytes * 8 / hopsCounter;

            if (info.estimatedFlowSendingRateImmediately >= MICE_FLOW_UNDER_THRESHOLD)
            {
                info.isElephantFlowImmediately = true;
            }
            else
            {
                info.isElephantFlowImmediately = false;
            }

            info.estimatedPacketSendingRateImmediately = accumulatedEstimatedPackets / hopsCounter;

            SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                "FlowKey: {} -> {}",
                                utils::ipToString(flowKey.srcIP),
                                utils::ipToString(flowKey.dstIP));
            SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                "Estimated packet sending rate (Immediately): {}",
                                info.estimatedFlowSendingRateImmediately);
        }
    }
}

void
FlowLinkUsageCollector::testCalAvgFlowSendingRatesRandomly()
{
    log_thread_ids("testCalAvgFlowSendingRatesRandomly");
    random_device rd;
    mt19937 gen(rd());
    uniform_int_distribution<> dist(500, 2000); // 500ms-2000ms between calls

    while (m_running.load())
    {
        calAvgFlowSendingRatesImmediately();

        int waitTime = dist(gen);

        SPDLOG_LOGGER_TRACE(Logger::instance(),
                            "FlowLinkUsageCollector::testCalAvgFlowSendingRatesRandomly() "
                            "Waiting for {} ms before next call...",
                            waitTime);
        this_thread::sleep_for(chrono::milliseconds(waitTime));
    }

    SPDLOG_LOGGER_INFO(Logger::instance(), "Exiting Loop of testCalAvgFlowSendingRatesRandomly");
}

inline string
FlowLinkUsageCollector::ourIpToString(uint32_t ipFront, uint32_t ipBack)
{
    string res;
    res = to_string((ipFront & 65535) >> 8) + "." + to_string(ipFront & 255) + "." +
          to_string(ipBack >> 24) + "." + to_string((ipBack >> 16) & 255);
    return res;
}

inline uint32_t
FlowLinkUsageCollector::ipFromFrontBack(uint32_t ipFront, uint32_t ipBack)
{
    // extract octets in network‐order
    uint8_t o1 = (ipFront >> 8) & 0xFF;
    uint8_t o2 = ipFront & 0xFF;
    uint8_t o3 = (ipBack >> 24) & 0xFF;
    uint8_t o4 = (ipBack >> 16) & 0xFF;

    // pack into a network‐order 32‑bit IP
    uint32_t netOrder =
        (uint32_t(o1) << 24) | (uint32_t(o2) << 16) | (uint32_t(o3) << 8) | (uint32_t(o4) << 0);

    return ntohl(netOrder);
}

void
FlowLinkUsageCollector::purgeIdleFlows()
{
    log_thread_ids("purgeIdleFlows");

    while (m_running.load())
    {
        const auto passStartedAt = steady_clock::now();
        int64_t now = utils::getCurrentTimeMillisSystemClock();
        uint64_t scannedFlows = 0;
        uint64_t purgedFlows = 0;

        for (auto& shard : m_flowInfoTableShards)
        {
            vector<FlowKey> toRemove;

            {
                std::shared_lock<std::shared_mutex> lk(shard.mutex);
                for (auto& [flowKey, info] : shard.table)
                {
                    ++scannedFlows;
                    if (now <= info.endTime)
                    {
                        continue;
                    }

                    int64_t idle_time = now - info.endTime;
                    if (idle_time >= FLOW_IDLE_TIMEOUT)
                    {
                        toRemove.push_back(flowKey);

                        SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                            "Now: {} End Time: {}",
                                            now,
                                            info.endTime);
                        SPDLOG_LOGGER_INFO(Logger::instance(),
                                           "Flow Key: {} -> {} idles",
                                           utils::ipToString(flowKey.srcIP),
                                           utils::ipToString(flowKey.dstIP));

                        SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                            "info.estimatedFlowSendingRatePeriodically: "
                                            "{}",
                                            info.estimatedFlowSendingRatePeriodically);
                    }
                }
            }

            if (!toRemove.empty())
            {
                std::unique_lock<std::shared_mutex> lk(shard.mutex);
                for (const auto& key : toRemove)
                {
                    purgedFlows += shard.table.erase(key);
                }
            }
        }
        const uint64_t passNanos = static_cast<uint64_t>(
            duration_cast<nanoseconds>(steady_clock::now() - passStartedAt).count());
        m_purgeScannedFlows.fetch_add(scannedFlows, std::memory_order_relaxed);
        m_purgedFlows.fetch_add(purgedFlows, std::memory_order_relaxed);
        m_purgePassNanos.fetch_add(passNanos, std::memory_order_relaxed);
        updateAtomicMax(m_purgePassMaxNanos, passNanos);
        m_purgePasses.fetch_add(1, std::memory_order_release);
        this_thread::sleep_for(chrono::milliseconds(1000));
    }

    SPDLOG_LOGGER_INFO(Logger::instance(), "Exiting Loop of purgeIdleFlows");
}

unordered_map<FlowKey, FlowInfo, FlowKeyHash>
FlowLinkUsageCollector::getFlowInfoTable()
{
    unordered_map<FlowKey, FlowInfo, FlowKeyHash> result;

    for (const auto& shard : m_flowInfoTableShards)
    {
        std::shared_lock<std::shared_mutex> lk(shard.mutex);
        result.insert(shard.table.begin(), shard.table.end());
    }

    return result;
}

nlohmann::json
FlowLinkUsageCollector::getFlowInfoJson()
{
    nlohmann::json result = nlohmann::json::array();

    for (const auto& shard : m_flowInfoTableShards)
    {
        std::shared_lock<std::shared_mutex> lk(shard.mutex);

        for (const auto& [flowKey, flowInfo] : shard.table)
        {
            nlohmann::json j;
            nlohmann::json agentPacketCounters = nlohmann::json::array();
            __uint128_t sampledPacketTotal = 0;
            __uint128_t estimatedPacketTotal = 0;
            uint64_t reportingAgentCount = 0;

            const auto clampToUint64 = [](__uint128_t value) {
                return value > static_cast<__uint128_t>(UINT64_MAX)
                           ? UINT64_MAX
                           : static_cast<uint64_t>(value);
            };

            for (const auto& [agentKey, stats] : flowInfo.agentFlowStats)
            {
                const __uint128_t sampledCount =
                    static_cast<__uint128_t>(stats.ingresspacketCountCurrent) +
                    static_cast<__uint128_t>(stats.egresspacketCountCurrent);
                const uint32_t effectiveSamplingRate = stats.samplingRate == 0 ? 1 : stats.samplingRate;
                const __uint128_t estimatedCount = sampledCount * effectiveSamplingRate;

                agentPacketCounters.push_back(
                    {{"agent_ip", agentKey.agentIP},
                     {"interface_port", agentKey.interfacePort},
                     {"sampling_rate", effectiveSamplingRate},
                     {"ingress_sampled_packet_count", stats.ingresspacketCountCurrent},
                     {"egress_sampled_packet_count", stats.egresspacketCountCurrent},
                     {"sampled_packet_count", clampToUint64(sampledCount)},
                     {"estimated_packet_count", clampToUint64(estimatedCount)}});

                if (sampledCount != 0)
                {
                    sampledPacketTotal += sampledCount;
                    estimatedPacketTotal += estimatedCount;
                    ++reportingAgentCount;
                }
            }

            j["src_ip"] = flowKey.srcIP;
            j["dst_ip"] = flowKey.dstIP;
            j["src_port"] = flowKey.srcPort;
            j["dst_port"] = flowKey.dstPort;
            j["protocol_id"] = flowKey.protocol;

            j["estimated_flow_sending_rate_bps_in_the_proceeding_1sec_timeslot"] =
                flowInfo.estimatedFlowSendingRatePeriodically;
            j["estimated_flow_sending_rate_bps_in_the_last_sec"] =
                flowInfo.estimatedFlowSendingRateImmediately;
            j["estimated_packet_rate_in_the_proceeding_1sec_timeslot"] =
                flowInfo.estimatedPacketSendingRatePeriodically;
            j["estimated_packet_rate_in_the_last_sec"] =
                flowInfo.estimatedPacketSendingRateImmediately;
            j["first_sampled_time"] = utils::formatTime(flowInfo.startTime);
            j["latest_sampled_time"] = utils::formatTime(flowInfo.endTime);
            j["path"] = nlohmann::json::array();
            // for (const auto& [node, interface] : m_allPathMap[{flowKey.srcIP, flowKey.dstIP}])
            // {
            //     j["path"].push_back({{"node", node}, {"interface", interface}});
            // }
            for (const auto& [node, interface] : flowInfo.flowPath)
            {
                j["path"].push_back({{"node", node}, {"interface", interface}});
            }

            j["avg_non_zero_hop_cumulative_byte_count"] = flowInfo.avgNonZeroHopCumulativeByteCount;
            j["sampled_packet_count"] =
                reportingAgentCount == 0 ? 0 : clampToUint64(sampledPacketTotal / reportingAgentCount);
            j["estimated_packet_count"] =
                reportingAgentCount == 0 ? 0 : clampToUint64(estimatedPacketTotal / reportingAgentCount);
            j["agent_packet_counters"] = std::move(agentPacketCounters);

            result.push_back(j);
        }
    }

    return result;
}

nlohmann::json
FlowLinkUsageCollector::getTopKFlowInfoJson(int k)
{
    SPDLOG_LOGGER_DEBUG(Logger::instance(), "getTopKFlowInfoJson k={}", k);

    nlohmann::json flowInfo = getFlowInfoJson();

    SPDLOG_LOGGER_DEBUG(Logger::instance(), "Total flows: {}", flowInfo.size());

    std::sort(
        flowInfo.begin(),
        flowInfo.end(),
        [](const nlohmann::json& a, const nlohmann::json& b) {
            return a["estimated_packet_rate_in_the_proceeding_1sec_timeslot"].get<uint64_t>() >
                   b["estimated_packet_rate_in_the_proceeding_1sec_timeslot"].get<uint64_t>();
        });

    nlohmann::json topKFlows = nlohmann::json::array();
    for (int i = 0; i < std::min(k, static_cast<int>(flowInfo.size())); ++i)
    {
        topKFlows.push_back(flowInfo[i]);
    }

    return topKFlows;
}

nlohmann::json
FlowLinkUsageCollector::getReceivedPacket(){
    nlohmann::json receivedPackets ;
    receivedPackets["recv_pkts"] = receivedPacketNumFromSocket.load(std::memory_order_relaxed);
    receivedPackets["drop_pkts"] = droppedPackets.load(std::memory_order_relaxed);
    return receivedPackets;
}

void
FlowLinkUsageCollector::setAllPaths(std::vector<sflow::Path> allPathsVector)
{
    for (const auto& path : allPathsVector)
    {
        uint32_t srcIp = path.front().first;
        uint32_t dstIp = path.back().first;

        // Number of switches = total nodes - 2 (source and destination)
        size_t switchCount = path.size() > 1 ? path.size() - 2 : 0;
        SPDLOG_LOGGER_TRACE(Logger::instance(),
                            "Path from {} -> {} passes through {} switches.",
                            srcIp,
                            dstIp,
                            switchCount);
        m_switchCountMap[{srcIp, dstIp}] = switchCount;

        m_allPathMap[{srcIp, dstIp}] = path;
    }

    // Print out the map
    // for (const auto& [key, value] : m_allPathMap)
    // {
    //     const auto& [srcIp, dstIp] = key;
    //     std::ostringstream oss;

    //     oss << "Path: ";
    //     for (const auto& [nodeId, port] : value)
    //     {
    //         oss << "(" << nodeId << ", " << port << ") ";
    //     }

    //     SPDLOG_LOGGER_DEBUG(Logger::instance(), "Flow from {} -> {}: {}", srcIp, dstIp,
    //     oss.str());
    // }

    SPDLOG_LOGGER_DEBUG(Logger::instance(), "m_allPathMap size {}", m_allPathMap.size());

    return;
}

std::map<std::pair<uint32_t, uint32_t>, Path>
FlowLinkUsageCollector::getAllPaths()
{
    return m_allPathMap;
}

void
FlowLinkUsageCollector::fetchAllDestinationPaths()
{
    try
    {
        // 1. Build and run the curl command
        //    -s: silent mode
        //    -H: set header
        const std::string cmd = "curl -s "
                                "-H \"User-Agent: NDT-client/1.1\" "
                                "\"http://" +
                                AppConfig::RYU_IP_AND_PORT + "/ryu_server/all_destination_paths\"";
        const std::string output = utils::execCommand(cmd);

        // 2. Parse JSON
        auto body = json::parse(output);

        // 3. Check status field
        if (!body.contains("status") || body["status"] != "success")
        {
            SPDLOG_LOGGER_WARN(Logger::instance(),
                               "Controller returned error or missing status: {}",
                               body.dump());
            return;
        }

        // 4. Extract paths array
        const auto& allPathsJson = body.at("all_destination_paths");
        std::vector<sflow::Path> paths;
        for (const auto& pathJson : allPathsJson)
        {
            sflow::Path p;
            for (const auto& nodeJson : pathJson)
            {
                uint64_t nodeId;
                if (nodeJson[0].is_string())
                {
                    nodeId = utils::ipStringToUint32(nodeJson[0].get<std::string>());
                }
                else
                {
                    nodeId = nodeJson[0].get<uint64_t>();
                }

                uint32_t port;
                if (nodeJson[1].is_string())
                {
                    port = static_cast<uint32_t>(std::stoi(nodeJson[1].get<std::string>()));
                }
                else
                {
                    port = nodeJson[1].get<uint32_t>();
                }

                p.emplace_back(nodeId, port);
            }
            if (!p.empty())
            {
                paths.push_back(std::move(p));
            }
        }

        // 5. Update and log
        setAllPaths(paths);
        SPDLOG_LOGGER_INFO(Logger::instance(), "Pulled {} paths from controller", paths.size());
    }
    catch (const std::exception& e)
    {
        SPDLOG_LOGGER_ERROR(Logger::instance(),
                            "Exception in pull_all_destination_paths (curl): {}",
                            e.what());
    }
}

void
FlowLinkUsageCollector::setAllPath(std::pair<uint32_t, uint32_t> ipPair, Path path)
{
    m_allPathMap[ipPair] = path;
}

std::vector<uint32_t>
FlowLinkUsageCollector::getAllHostIps()
{
    std::set<uint32_t> allHostIps;
    std::map<std::pair<uint32_t, uint32_t>, sflow::Path> allPaths = getAllPaths();

    for (const auto& [flowPair, path] : allPaths)
    {
        allHostIps.insert(flowPair.first);  // srcIp
        allHostIps.insert(flowPair.second); // dstIp
    }

    std::vector<uint32_t> hostIpList(allHostIps.begin(), allHostIps.end());

    return hostIpList;
}

void
FlowLinkUsageCollector::printAllPathMap()
{
    for (const auto& [key, value] : m_allPathMap)
    {
        const auto& [srcIp, dstIp] = key;
        std::ostringstream oss;

        oss << "Path: ";
        for (const auto& [nodeId, port] : value)
        {
            oss << "(" << nodeId << ", " << port << ") ";
        }

        SPDLOG_LOGGER_DEBUG(Logger::instance(),
                            "Flow from {} -> {}: {}",
                            utils::ipToString(srcIp),
                            utils::ipToString(dstIp),
                            oss.str());
    }
}

using Rule = std::tuple<uint32_t, uint32_t, uint32_t, uint32_t>;

// (net, mask, outPort, priority)

static inline uint32_t
popcount32(uint32_t x)
{
#if defined(__GNUG__) || defined(__clang__)
    return static_cast<uint32_t>(__builtin_popcount(x));
#else
    // portable fallback
    uint32_t c = 0;
    while (x)
    {
        x &= (x - 1);
        ++c;
    }
    return c;
#endif
}

std::optional<size_t>
FlowLinkUsageCollector::getSwitchCount(std::pair<uint32_t, uint32_t> ipPair)
{
    // 1. Lock the mutex for thread-safe reading.
    // A shared_lock allows multiple readers at the same time.
    std::shared_lock<std::shared_mutex> lock(m_switchCountMapMutex);

    // 2. Use the .find() method to look for the key.
    // This is safer than operator[] because it doesn't insert a new element if the key isn't found.
    auto it = m_switchCountMap.find(ipPair);

    // 3. Check if the iterator is valid (i.e., the key was found).
    if (it != m_switchCountMap.end())
    {
        // The key exists, return the associated value (the switch count).
        return it->second;
    }

    // 4. The key was not found, return an empty optional to indicate failure.
    return std::nullopt;
}

std::map<std::pair<uint32_t, uint32_t>, size_t>
FlowLinkUsageCollector::getAllSwitchCounts()
{
    // 1. Acquire a shared lock for thread-safe reading of the map.
    std::shared_lock<std::shared_mutex> lock(m_switchCountMapMutex);

    // 2. Return a copy of the entire map. This is thread-safe because
    //    the caller gets a snapshot of the data and doesn't hold a lock.
    return m_switchCountMap;
}

json
FlowLinkUsageCollector::getPathBetweenHostsJson(const std::string& srcHostName,
                                                const std::string& dstHostName)
{
    // 1. Find hosts using the member variable m_topologyAndFlowMonitor
    auto srcHostOpt = m_topologyAndFlowMonitor->findVertexByDeviceName(srcHostName);
    auto dstHostOpt = m_topologyAndFlowMonitor->findVertexByDeviceName(dstHostName);

    // 2. Handle cases where one or both hosts are not found
    if (!srcHostOpt.has_value() || !dstHostOpt.has_value())
    {
        json errorJson;
        errorJson["error"] = "One or both hosts could not be found in the topology.";
        if (!srcHostOpt.has_value())
        {
            errorJson["missing_hosts"].push_back(srcHostName);
        }
        if (!dstHostOpt.has_value())
        {
            errorJson["missing_hosts"].push_back(dstHostName);
        }
        return errorJson.dump();
    }

    // 3. Get the IP addresses
    auto graph = m_topologyAndFlowMonitor->getGraph();
    uint32_t srcIp = graph[*srcHostOpt].ip[0];
    uint32_t dstIp = graph[*dstHostOpt].ip[0];

    // 4. Retrieve the path map from this collector
    auto allPaths = this->getAllPaths();
    auto it = allPaths.find({srcIp, dstIp});

    if (it == allPaths.end())
    {
        return "{\"error\":\"No active or known path found between the specified hosts.\"}";
    }

    const auto& path = it->second;

    // 5. Format the result
    json result;
    json pathJson = json::array();

    if (path.size() > 2)
    {
        for (size_t i = 1; i < path.size() - 1; ++i)
        {
            uint64_t dpid = path[i].first;
            auto switchVertexOpt = m_topologyAndFlowMonitor->findSwitchByDpid(dpid);
            if (switchVertexOpt.has_value())
            {
                pathJson.push_back(graph[*switchVertexOpt].deviceName);
            }
            else
            {
                pathJson.push_back("unknown_switch_dpid_" + std::to_string(dpid));
            }
        }
    }

    result["source_host"] = srcHostName;
    result["destination_host"] = dstHostName;
    result["switch_path"] = pathJson;

    return result;
}

void
FlowLinkUsageCollector::calFlowPathByQueried()
{
    log_thread_ids("calFlowPathByQueried");
    using MapT = std::remove_reference_t<decltype(m_flowInfoTable)>;
    using FlowInfoKey = typename MapT::key_type;

    while (m_running.load(std::memory_order_relaxed))
    {
        // Snapshot keys under a shared/read lock
        std::vector<FlowInfoKey> keys;

        for (const auto& shard : m_flowInfoTableShards)
        {
            std::shared_lock<std::shared_mutex> lk(shard.mutex);
            keys.reserve(keys.size() + shard.table.size());
            for (const auto& kv : shard.table)
            {
                keys.push_back(kv.first);
            }
        }

        for (const auto& flowKey : keys)
        {
            sflow::Path path;
            bool ok = true;

            ndtClassifier::FlowKey fk{};
            fk.ipProto = flowKey.protocol;
            fk.ipv4Dst = ntohl(flowKey.dstIP);
            fk.ipv4Src = ntohl(flowKey.srcIP);
            fk.tpDst = flowKey.dstPort;
            fk.tpSrc = flowKey.srcPort;
            fk.ethType = 0x0800;

            SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                "flow {}:{} to {}:{} proto num {}",
                                fk.ipv4Src,
                                fk.tpSrc,
                                fk.ipv4Dst,
                                fk.tpDst,
                                fk.ipProto);

            if (fk.ipv4Src == 0 || fk.ipv4Dst == 0)
            {
                ok = false;
                SPDLOG_LOGGER_WARN(Logger::instance(), "fk.ipv4Src == 0 || fk.ipv4Dst == 0");
            }
            else
            {
                auto edgeOpt = m_topologyAndFlowMonitor->findEdgeByHostIp(flowKey.srcIP);
                if (!edgeOpt.has_value())
                {
                    ok = false;
                    SPDLOG_LOGGER_WARN(
                        Logger::instance(),
                        "edge not found flow: {} to {} protocol {} srcPort {} dstPort {}",
                        utils::ipToString(flowKey.srcIP),
                        utils::ipToString(flowKey.dstIP),
                        flowKey.protocol,
                        flowKey.srcPort,
                        flowKey.dstPort);
                }
                else
                {
                    auto edge = *edgeOpt;

                    auto graph = m_topologyAndFlowMonitor->getGraph();

                    path.push_back(std::make_pair(flowKey.srcIP, graph[edge].dstInterface));

                    int hop = 0;
                    for (hop = 0; hop < 100; ++hop)
                    {
                        auto srcSw = boost::target(edge, graph);

                        // Reached host vertex?
                        if (graph[srcSw].dpid == 0)
                        {
                            auto it = std::find(graph[srcSw].ip.begin(),
                                                graph[srcSw].ip.end(),
                                                flowKey.dstIP);
                            if (it != graph[srcSw].ip.end())
                            {
                                path.push_back(std::make_pair(flowKey.dstIP, 0));
                            }
                            break;
                        }

                        auto effect = m_classifier->lookup(graph[srcSw].dpid, fk);
                        if (!effect || effect->outputPorts.empty())
                        {
                            ok = false;
                            break;
                        }

                        uint32_t outPort = effect->outputPorts.front();

                        SPDLOG_LOGGER_DEBUG(Logger::instance(),
                                            "effect outputPorts.size(): {} outputPorts.front() {}",
                                            effect->outputPorts.size(),
                                            outPort);

                        path.push_back(std::make_pair(graph[srcSw].dpid, outPort));

                        auto nextEdgeOpt = m_topologyAndFlowMonitor->findEdgeByDpidAndPort(
                            std::make_pair(graph[srcSw].dpid, outPort));

                        if (!nextEdgeOpt.has_value())
                        {
                            ok = false;
                            SPDLOG_LOGGER_WARN(Logger::instance(),
                                               "edge not found by dpid/port {}:{}",
                                               graph[srcSw].dpid,
                                               outPort);
                            break;
                        }

                        edge = *nextEdgeOpt;
                    }

                    if (hop >= 100)
                    {
                        ok = false;
                        SPDLOG_LOGGER_WARN(Logger::instance(),
                                           "Exceed 100 hop (potential loop) {} -> {}",
                                           utils::ipToString(flowKey.srcIP),
                                           utils::ipToString(flowKey.dstIP));
                    }
                }
            }

            auto& shard = getFlowShard(flowKey);
            std::unique_lock<std::shared_mutex> lk(shard.mutex);
            auto it = shard.table.find(flowKey);
            if (it != shard.table.end())
            {
                it->second.flowPath = ok ? std::move(path) : sflow::Path{};
            }
        }

        std::this_thread::sleep_for(std::chrono::microseconds(1000));
    }
}

size_t
FlowLinkUsageCollector::getFlowShardIndex(const FlowKey& key) const
{
    static_assert((FLOW_TABLE_SHARD_COUNT & (FLOW_TABLE_SHARD_COUNT - 1)) == 0,
                  "FLOW_TABLE_SHARD_COUNT must be power of two");

    return FlowKeyHash{}(key) & (FLOW_TABLE_SHARD_COUNT - 1);
}

FlowLinkUsageCollector::FlowTableShard&
FlowLinkUsageCollector::getFlowShard(const FlowKey& key)
{
    return m_flowInfoTableShards[getFlowShardIndex(key)];
}

const FlowLinkUsageCollector::FlowTableShard&
FlowLinkUsageCollector::getFlowShard(const FlowKey& key) const
{
    return m_flowInfoTableShards[getFlowShardIndex(key)];
}

} // namespace sflow
