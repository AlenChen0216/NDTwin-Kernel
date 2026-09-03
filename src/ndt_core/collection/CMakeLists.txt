# src/ndt_core/collection/CMakeLists.txt
add_library(NdtCore_CollectionLib STATIC
    FlowLinkUsageCollector.cpp
    TopologyAndFlowMonitor.cpp
    Classifier.cpp
)

if(NDTWIN_USE_BLOCKING_RECVMMSG)
    target_compile_definitions(NdtCore_CollectionLib PRIVATE NDTWIN_USE_BLOCKING_RECVMMSG=1)
endif()

if(NDTWIN_ENABLE_DPDK)
    target_compile_definitions(NdtCore_CollectionLib PRIVATE NDTWIN_HAS_DPDK=1)
    target_link_libraries(NdtCore_CollectionLib PRIVATE PkgConfig::DPDK)
endif()
