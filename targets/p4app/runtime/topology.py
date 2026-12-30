# NOTE: custom_topo with hard codes
from mininet.topo import Topo

switch_name = "s1"

def hostIP(i, mask=False, mode='l3'):
    if mode == 'l3':
        if mask:
            return '10.0.{}.10/24'.format(i)
        else:
            return '10.0.{}.10'.format(i)
    elif mode == 'l2':
        if mask:
            return '10.0.10.{}/24'.format(i)
        else:
            return '10.0.10.{}'.format(i)
    else:
        assert mode != 'l2' and mode != 'l3'
        exit(1)

def hostMAC(i):
    return '00:00:00:00:00:{:02x}'.format(i)

def switchIP(i, mode='l3'):
    if mode == 'l3':
        return '10.0.{}.1'.format(i)
    elif mode == 'l2':
        return "10.0.10.0"
    else:
        assert mode != 'l2' and mode != 'l3'
        exit(1)

def switchMAC(i):
    return '00:aa:bb:00:00:{:02x}'.format(i)


class CustomTopo(Topo):
    def __init__(self, num_hosts, mode, **opts):
        Topo.__init__(self, **opts)
        switch = self.addSwitch(switch_name)

        for i in range(1, num_hosts+1):
            host = self.addHost('h{}'.format(i), ip=hostIP(i, mask=True), mac=hostMAC(i))
            self.addLink(host, switch, port2=i) # port2: dest port
            # NOTE: Only responsible for L2 connectivity
            # gateway, etc. does not seem to be set by default


def setup_host_entries(net, num_hosts, mode='l3'):
    for i in range(1, num_hosts+1):
        h = net.get('h{}'.format(i))
        if mode == "l2":
            h.setDefaultRoute('dev {}'.format(h.defaultIntf().name))
        elif mode == "l3":
            h.setARP(switchIP(i), switchMAC(i))
            h.setDefaultRoute(
                'dev {} via {}'.format(h.defaultIntf().name, switchIP(i)))
        else:
            assert mode != 'l2' and mode != 'l3'
            exit()
