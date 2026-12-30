# NOTE: custom_topo with hard codes
from mininet.topo import Topo

switch_name = "s1"

def hostIP(i, mask=False, mode='l3'):
    if mode == 'l3':
        if mask:
            return f"10.0.{i}.10/24"
        else:
            return f"10.0.{i}.10"
    elif mode == 'l2':
        if mask:
            return f"10.0.10.{i}/24"
        else:
            return f"10.0.10.{i}"
    else:
        assert mode != 'l2' and mode != 'l3'
        exit(1)

def hostMAC(i):
    return f'00:00:00:00:00:{i:02x}'

def switchIP(i, mode='l3'):
    if mode == 'l3':
        return f"10.0.{i}.1"
    elif mode == 'l2':
        return "10.0.10.0"
    else:
        assert mode != 'l2' and mode != 'l3'
        exit(1)

def switchMAC(i):
    return f'00:aa:bb:00:00:{i:02x}'


class CustomTopo(Topo):
    def __init__(self, num_hosts, mode, **opts):
        Topo.__init__(self, **opts)
        switch = self.addSwitch(switch_name)

        for i in range(1, num_hosts+1):
            host = self.addHost(f'h{i}', ip=hostIP(i, mask=True), mac=hostMAC(i))
            self.addLink(host, switch, port2=i) # port2: dest port
            # NOTE: Only responsible for L2 connectivity
            # gateway, etc. does not seem to be set by default


def setup_host_entries(net, num_hosts, mode='l3'):
    for i in range(1, num_hosts+1):
        h = net.get(f'h{i}')
        if mode == "l2":
            h.setDefaultRoute(f"dev {h.defaultIntf().name}")
        elif mode == "l3":
            h.setARP(switchIP(i), switchMAC(i))
            h.setDefaultRoute(
                f"dev {h.defaultIntf().name} via {switchIP(i)}")
        else:
            assert mode != 'l2' and mode != 'l3'
            exit()
