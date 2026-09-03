## normal socket 

確認目前 interface `enp2s0`是否存在，不在則使用 `sudo dpdk-devbind.py -b=ixgbe 0000:02:00.0` 改回一般driver

之後，賦予 IP `sudo ip addr add 10.10.10.248/32 dev enp2s0` 並 cd 到 `./build` 跑 `sudo -E bin/ndtwin_kernel --loglevel info` 

## DPDK 

先 `sudo modprobe vfio-pci` 之後 `sudo dpdk-devbind.py -b=vfio-pci 0000:02:00.0` 把網卡改成用DPDK的driver

之後， cd 到 `./build-dpdk-release` 並跑 `sudo -E bin/ndtwin_kernel --loglevel info` 

**要注意get_cpu設定的file_name**