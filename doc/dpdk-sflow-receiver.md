# DPDK sFlow receiver deployment

NDTwin can receive sFlow through either the default Linux UDP socket or an optional DPDK
receiver. The DPDK receiver supports one IPv4 RX queue on one configured PCI device and
passes complete UDP/6343 payloads to the existing sFlow workers.

## Build and configuration

The host must have the matching development package and pkg-config metadata installed:

```bash
sudo apt install libdpdk-dev pkg-config
cmake -S . -B build-dpdk -DNDTWIN_ENABLE_DPDK=ON
cmake --build build-dpdk -j
```

The default build remains independent of DPDK:

```bash
cmake -S . -B build -DNDTWIN_ENABLE_DPDK=OFF
cmake --build build -j
```

`setting/AppConfig.hpp` is ignored by Git. Copy the DPDK keys from
`setting/AppConfig.hpp.example` into an existing local file before enabling the backend.
`USE_DPDK` remains `false` by default. A DPDK-capable binary still uses the normal socket
backend until `USE_DPDK=true`.

The EAL arguments are deliberately separate from NDTwin's main command line because both
DPDK and the application use short options such as `-l`.

## NIC preparation

The intended ingress device is `0000:02:00.0` (`enp2s0`, collector address
`10.10.10.248`). Never bind management device `0000:07:00.0` (`enp7s0`) to DPDK.

Reserve hugepages and confirm the device before binding it:

```bash
sudo dpdk-hugepages.py --reserve 1G
sudo modprobe vfio-pci
sudo dpdk-devbind.py --status
sudo dpdk-devbind.py --bind=vfio-pci 0000:02:00.0
```

Use VFIO with IOMMU support. Binding the NIC removes it from the Linux network stack. This
receiver has no TX queue and does not answer ARP, so the exporter or last-hop router must
have a static neighbor entry mapping `10.10.10.248` to the NIC's DPDK MAC address before
sFlow is redirected.

The configured EAL allowlist must expose exactly the configured PCI function. DPDK startup
fails explicitly if it cannot initialize EAL, find that device, create the RX queue, or
create the fragment table; it never falls back to the socket path.

## Shutdown and rollback

Stop NDTwin before rebinding the NIC. The receiver stops the port, releases mbufs and
fragment state, and cleans up EAL in its RX thread.

To restore the Linux driver:

```bash
sudo dpdk-devbind.py --bind=ixgbe 0000:02:00.0
sudo dpdk-devbind.py --status
```

Restore the interface address through the host's normal network-manager configuration, then
remove the static neighbor entry after the kernel interface can answer ARP again.

## Supported scope

The initial implementation supports Ethernet II, up to two VLAN tags, IPv4 with options,
UDP destination port 6343, IPv4 reassembly, and raw binary or JSON sFlow payloads. It does
not support IPv6 sFlow, multiple ports/queues, RSS, TX/ARP handling, zero-copy parsing, or
restarting the DPDK backend in the same process.
