---
title: Hybrid setups and connectivity
level: pro
minutes: 50
summary: Choose and size a private link between a data center and the cloud, set up routes and names, and find the broken layer when a job cannot connect.
---

## The problem

The orders database stays in the data center. The new lakehouse is in the cloud. Each night a cloud job must read from that database. This is a **hybrid** setup: one system in two places.

Your first test gives this:

```text
connection to server at "orders-db.corp.example" (10.20.5.17), port 5432 failed: Connection timed out
```

The database is fine. So is the job. Between them are a private network, two routers, a tunnel, three firewalls and two name servers, owned by four teams. "The network is broken" will get you nowhere. You must be able to say **which layer** is broken.

## Do you need a private link at all?

Often there is a simpler way. Compare who opens the connection.

| Pattern | How it works | Good when |
|---|---|---|
| **Push out** | A job on-prem sends files to cloud storage over HTTPS | Files, no return traffic needed |
| **Agent** | A small program on-prem connects **out** on port 443 and does the reading | A managed service needs an on-prem database |
| **Private link** | Networks are joined by a VPN or a dedicated line | Many systems, steady traffic, both directions |

An example of an agent is the **self-hosted integration runtime** of Azure Data Factory. It opens outgoing HTTPS connections, so nobody must open the data center to the internet. AWS DataSync agents work in a similar way. For one database, an agent can be ready long before a dedicated line.

The rest of this lesson is about the private link.

## VPN or dedicated line

A **VPN** (virtual private network) is an encrypted tunnel over the normal internet. A **dedicated line** is a private connection from your building, or a nearby meeting point, to the provider.

| | VPN | Dedicated line |
|---|---|---|
| AWS | Site-to-Site VPN | Direct Connect |
| Azure | VPN Gateway | ExpressRoute |
| Google Cloud | Cloud VPN (HA VPN) | Cloud Interconnect |
| Time to set up | Hours to days | Often weeks or more: contracts and cables |
| Speed | AWS: up to 1.25 Gbps for a standard tunnel. Google: about 1 to 3 Gbps per tunnel | Up to 100 Gbps and more |
| Delay | Changes with the internet | Steady |
| Encrypted | Yes, with IPsec | **No, not by default** |

The last row is a common wrong belief. "Private" means that others do not share the path. It does not mean encrypted. On all three clouds you must add encryption yourself: TLS in the application, a VPN on top of the line, or **MACsec**. MACsec encrypts only the cable between your router and the provider's, not the way to the database.

A common design is a dedicated line for daily work and a VPN as the reserve.

```flow
{"title":"One read, with a reserve path","nodes":[{"id":"job","label":"Job in the cloud","col":0,"row":0,"detail":"Runs in a private subnet, 10.80.12.0/24. Its security group must allow **outgoing** traffic to 10.20.5.17 on port 5432."},{"id":"hub","label":"Cloud router","col":1,"row":0,"detail":"On AWS a **Transit Gateway**, a central router for many networks. Its route table must know 10.20.0.0/16. The subnet's own route table must point here too."},{"id":"dx","label":"Dedicated line","col":2,"row":0,"detail":"The normal path. Steady delay, not encrypted by itself."},{"id":"vpn","label":"VPN, two tunnels","col":2,"row":1,"detail":"The reserve. Set up **both** tunnels. It has less speed, so the large nightly load may not fit when it is in use."},{"id":"fw","label":"On-prem firewall","col":3,"row":0,"detail":"Allows only this source range, this server and this port. Keeps logs: the best place to see whether packets arrive at all."},{"id":"db","label":"Orders database","col":4,"row":0,"detail":"Must listen on its network address and accept this client. Its server needs a **route back** to 10.80.0.0/16."}],"edges":[["job","hub","to 10.20.5.17"],["hub","dx","normal"],["hub","vpn","if line is down"],["dx","fw","packets"],["vpn","fw","packets"],["fw","db","port 5432"]]}
```

## Addresses and routes

Every network has a range of addresses, written as a **CIDR** block. `10.20.0.0/16` means all addresses that start with `10.20`. A **route table** says: for this range, send packets there. Two rules explain most problems.

**Rule 1: ranges must not overlap.** If both sides use `10.20.x.x`, a router cannot know which side you mean.

**Rule 2: the most specific route wins.** The longer the number after the slash, the smaller the range, and the stronger the route.

You can check both with Python before you order anything:

```python
import ipaddress as ip

office = ip.ip_network("10.20.0.0/16")
for vpc in ("10.80.0.0/16", "10.20.128.0/17", "10.21.0.0/16"):
    print(vpc, "overlaps" if office.overlaps(ip.ip_network(vpc)) else "ok")

routes = {"10.80.0.0/16": "local", "10.0.0.0/8": "transit gateway",
          "10.20.5.0/24": "vpn", "0.0.0.0/0": "internet"}

def next_hop(address):
    a = ip.ip_address(address)
    hits = [ip.ip_network(r) for r in routes if a in ip.ip_network(r)]
    best = max(hits, key=lambda n: n.prefixlen)
    return f"{address} -> {routes[str(best)]} ({best})"

for a in ("10.20.5.17", "10.20.9.9", "8.8.8.8"):
    print(next_hop(a))
```

```output
10.80.0.0/16 ok
10.20.128.0/17 overlaps
10.21.0.0/16 ok
10.20.5.17 -> vpn (10.20.5.0/24)
10.20.9.9 -> transit gateway (10.0.0.0/8)
8.8.8.8 -> internet (0.0.0.0/0)
```

Look at the first address. Somebody left a small route for `10.20.5.0/24` to the VPN. The database traffic now uses the slow reserve, while the expensive line is idle. Nothing is "down", so no alarm rings.

**Static or dynamic?** With static routes, people type the ranges in. With **BGP** (Border Gateway Protocol), the routers tell each other which ranges they can reach, and stop when a path dies. Use BGP when you have two paths: otherwise the change to the reserve depends on a person.

One AWS detail to know: for the same range on a virtual private gateway, AWS prefers Direct Connect routes, then **static** VPN routes, then VPN routes learned by BGP.

## Names

The job uses the name `orders-db.corp.example`. Cloud name servers do not know your company's private names, and your servers do not know the cloud's. You must connect them in both directions. On AWS this is done with Route 53 Resolver endpoints: **outbound** for cloud asking on-prem, **inbound** for on-prem asking the cloud. Azure has DNS Private Resolver, and Google has forwarding zones in Cloud DNS.

The same question appears for storage. If on-prem servers should reach S3 over the private line, they need an S3 **interface endpoint**, which has private addresses in your network. The simpler S3 *gateway* endpoint does not work from on-prem.

## Find the broken layer

Always test from the **same place as the job**: same subnet, same identity. Your laptop proves nothing.

```steps
{"title":"Five tests, in this order","steps":[{"title":"1. Name","text":"Do you get the private address you expect? A public address or no answer means a DNS problem.","code":"dig +short orders-db.corp.example"},{"title":"2. Port","text":"This one test covers routes, firewalls and the listening database. Read the result carefully: **timed out** means packets are lost (route or firewall). **Connection refused** means you reached the server, but nothing listens there, or a firewall actively said no.","code":"nc -vz -w 5 orders-db.corp.example 5432"},{"title":"3. Way back","text":"If it times out, look at the on-prem firewall log. If the packet arrived and the answer never came back, the return route to 10.80.0.0/16 is missing, or the answer takes another path and a firewall drops it."},{"title":"4. Large packets","text":"Login works, small queries work, large results hang? Suspect packet size. AWS VPN allows at most 1446 bytes and does not support automatic discovery of the size. Set the TCP segment size (MSS) on your router.","code":"ping -M do -s 1372 10.20.5.17   # Linux: do not split; 1372 + 28 = 1400 bytes"},{"title":"5. Encryption and login","text":"Now test the certificate and the account. Errors here are not the network team's work.","code":"psql \"host=orders-db.corp.example dbname=shop user=etl_reader sslmode=verify-full\" -c 'SELECT 1'"}]}
```

`ping` without an answer proves little, because many firewalls block it on purpose. Test the real port.

## Size the link

How long does the nightly load of 80 GB take on one standard VPN tunnel? Count bits, and never plan with the full speed. At 60% of 1.25 Gbps:

80 GB x 8 = 640 gigabits. 640 / 0.75 = 853 seconds, about **14 minutes**. Good.

A reload of 12 TB on the same tunnel takes about **36 hours**. It would also fill the path for everyone else. So limit the speed of large copies, compress first, and run them at night. If this happens often, that is your reason for a dedicated line.

Distance matters too. If each request waits 30 ms for the answer, a job that reads one row at a time needs over 8 hours for a million rows. Read in large batches. In a Spark or JDBC read, set the fetch size. For PostgreSQL the default is to fetch all rows at once, while Oracle's driver fetches only 10 at a time.

## In production

- **Two of everything that can fail.** Two tunnels on one router still share that router, its power and its internet provider. AWS offers its 99.99% service level for Direct Connect only for designs with several connections in more than one location.
- **Practise the switch.** Turn off the main path on purpose twice a year. Measure how long it takes, and whether the nightly load still fits on the reserve.
- **Watch the result as well as the link.** Alarms for tunnel state, BGP state and used speed, plus "no new data by 05:00". A healthy tunnel can carry a dead pipeline.
- **Open as little as possible.** One source range, one server, one port, a read-only account. "Any to any, just for the test" stays for years.
- **Plan addresses centrally.** One list of ranges for all sites, clouds and future projects. Changing an address range later is painful.
- **Expect maintenance.** Providers restart tunnel endpoints. With both tunnels in use and retries in your jobs, you will hardly notice.
- **Know what is billed.** Usually the connection per hour, data leaving the cloud, and the central router per GB. Look at the providers' price pages before you design a path that moves the same data twice.

> **Interview:** "The VPN is up but the job times out." Say the layers in order: name, route there, firewall, listener, route back. Then say which test separates them.

## Common mistakes

- **Only one tunnel configured.** Symptom: an outage during provider maintenance. Fix: configure both and test each one alone.
- **Forgetting the route back.** Symptom: timeout, while the on-prem firewall shows the packet arriving. Fix: add the cloud range on the on-prem router.
- **Treating the dedicated line as encrypted.** Symptom: a finding in the security audit. Fix: TLS to the database, and MACsec or a VPN if policy asks for it.
- **Choosing the default range for a new cloud network.** Symptom: it overlaps with the office and cannot be joined. Fix: take a range from the central list first.
- **Hard-coded addresses in jobs.** Symptom: the job breaks when the database moves. Fix: use names, and set up DNS in both directions.
- **A large backfill at 10 in the morning.** Symptom: shops complain about slow tills. Fix: limit the speed and run it at night.

## Practice

```exercise
{"task":"A cloud job at 10.80.12.9 cannot reach 10.20.5.17:5432. Facts: `dig` gives 10.20.5.17. `nc` times out. The on-prem firewall log shows the packet arriving and allowed. The database listens on 0.0.0.0:5432, and local clients work. What is the most likely cause, and how do you prove it?","hint":"The way there works. What does the database server do with its answer?","solution":"Most likely the way back is broken: the database server or the on-prem router has no route to 10.80.0.0/16, or the answer goes out by another path and a firewall drops it because it never saw the first packet there.\nProve it on the database server:\n  ip route get 10.80.12.9          # where does it send the answer?\n  tcpdump -ni any host 10.80.12.9  # request comes in, answer goes out?\nIf the answer leaves by the internet gateway, add the route for 10.80.0.0/16 to the private link.\nAlso rule out a firewall on the database server itself: tcpdump sees packets before it drops them.","lang":"text"}
```

```exercise
{"task":"Choose a connection for each: (a) a partner sends one 200 MB file per day; (b) Azure Data Factory reads one on-prem SQL Server table each night; (c) 15 systems exchange data all day in both directions, 3 TB a day, and payments must be encrypted.","hint":"Start with the simplest pattern that fits. For (c), check the average speed.","solution":"(a) Push over HTTPS to cloud storage with a narrow, expiring permission. No network link needed.\n(b) A self-hosted integration runtime on-prem. Only outgoing port 443. Install it on two machines so that one can fail.\n(c) A dedicated line. 3 TB a day is about 280 Mbps on average, with much higher peaks, and many systems need steady delay. Two connections in different locations, or a VPN as reserve if it can carry the important part. Encrypt payments with TLS, or a VPN over the line, because the line itself is not encrypted.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Is traffic on Direct Connect, ExpressRoute or Cloud Interconnect encrypted by default?","options":["Yes, because the line is private","No, you must add encryption","Only on Azure"],"answer":1,"why":"Private means separate, not secret. Add TLS, IPsec or MACsec, depending on which part must be protected."},{"q":"Routes exist for 10.0.0.0/8 (line) and 10.20.5.0/24 (VPN). Where does a packet to 10.20.5.17 go?","options":["To the VPN","To the dedicated line","Half to each"],"answer":0,"why":"The most specific range wins, whatever its speed or price."},{"q":"`nc` says 'connection refused'. What does it tell you?","options":["The route is missing","The name was not found","Something answered: the way there and back works"],"answer":2,"why":"A refusal is an answer, normally from the server, where no program listens on that port. A missing route usually gives a timeout."},{"q":"Login works, but large query results hang forever over the VPN. What do you suspect?","options":["A wrong password","Packets that are too large for the tunnel","An overlapping address range"],"answer":1,"why":"Small packets fit, full ones do not. Lower the MSS on the router. A wrong password would stop the login."},{"q":"Why does an agent such as a self-hosted integration runtime need no opening for incoming traffic?","options":["It connects out to the cloud service over HTTPS","It copies the database into the cloud first","It uses its own dedicated line"],"answer":0,"why":"The agent starts the connection and receives its work over it. The firewall only needs to allow outgoing traffic on port 443."},{"q":"Two VPN tunnels end on the same office router. Which failure do they not cover?","options":["The provider restarts one tunnel endpoint","One tunnel loses its encryption session","The router loses power"],"answer":2,"why":"Both tunnels share this router. A second device, on other power and another internet provider, covers it."}]
```

```cards
[{"q":"Hybrid setup","a":"Systems in a data center and in a cloud that work together."},{"q":"VPN or dedicated line?","a":"VPN: quick, encrypted, speed varies. Dedicated line: steady and fast, slow to order, not encrypted by default."},{"q":"CIDR block","a":"A range of addresses, such as 10.20.0.0/16."},{"q":"Most specific route wins","a":"The matching route with the longest prefix is used, for example /24 before /8."},{"q":"BGP","a":"The protocol routers use to tell each other which ranges they can reach. Makes automatic failover possible."},{"q":"Timeout or refused?","a":"Timeout: packets are lost on the way there or back. Refused: something answered, but not the program."},{"q":"MTU problem","a":"Small queries work, large results hang. Packets are too large for the tunnel."},{"q":"Interface endpoint for S3","a":"Private addresses for S3 inside your network. Works from on-prem; the gateway endpoint does not."}]
```

## Sources

- [AWS Site-to-Site VPN: quotas, bandwidth and MTU](https://docs.aws.amazon.com/vpn/latest/s2svpn/vpn-limits.html)
- [AWS Site-to-Site VPN: route priority](https://docs.aws.amazon.com/vpn/latest/s2svpn/vpn-route-priority.html)
- [AWS Direct Connect: encryption in transit](https://docs.aws.amazon.com/directconnect/latest/UserGuide/encryption-in-transit.html)
- [Azure ExpressRoute: about encryption](https://learn.microsoft.com/en-us/azure/expressroute/expressroute-about-encryption)
- [Google Cloud Interconnect overview](https://docs.cloud.google.com/network-connectivity/docs/interconnect/concepts/overview)
- [Amazon S3: interface endpoints and on-premises access](https://docs.aws.amazon.com/AmazonS3/latest/userguide/privatelink-interface-endpoints.html)
