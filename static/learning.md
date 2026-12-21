High level:
1) client pareses magenet
2) torrent kee identity (infohash) identify hoti h
3) client peers discover krta h??
4) peers k sth connection establish krta h 
5) bep etc are all bittorrent protocols and bittorrent handshake hota h
6) peers sy peices request krta h
7) pieces ko assemble krr k file complete krta h

---
.torrent file/magnet link (download hony wali file kee info)

|

tracker/dht (peers discovery methods) DHT (Distributed Hash Table) ek decentralized phonebook hai BitTorrent peers ke liye.

|

peers (dosry computers jo file share krr rhy hein)

|

piece exchange (file k choty peices download aur verify krna)

|

complette file download

---
## 1. Peers kya hote hain?

Peers woh doosre users/computers hain jo is waqt internet par wahi file download ya share kar rahe hain.

Har peer ki ek pehchan hoti hai: IP address + Port (jaise 203.0.113.10:51413).
Peers 2 tarah ke hote hain:
Seeder: Jiske paas 100% poori file hai aur woh doosron ko de raha hai.
Leecher: Jo aapki tarah abhi download kar raha hai (kuch pieces mil chuke hain, baaki maang raha hai).
Aapka client inhi peers se directly connect karke pieces maangta hai aur SHA-1 se verify karke disk par save karta hai (internal/p2p/client.go, internal/torrent/download.go).
## 2. Trackers kya hote hain?

Ab sawal aata hai: Aapke computer ko kaise pata chalega ke is waqt duniya me kis IP address ke paas yeh file hai?

Yahan Tracker kaam aata hai.

Tracker ek "Phonebook / Directory Server" jaisa hota hai.
Tracker ke paas file khud nahi hoti (woh video/ISO save nahi karta).
Uske paas sirf yeh list hoti hai ke: "Is InfoHash (file ID) ke liye kaun-kaun se Peers online hain."

Flow kuch aisa hota hai:

Aapka client sabse pehle tracker (http://... ya udp://...) ko request bhejta hai: "Mujhe is torrent ke peers ki list do" (internal/tracker/tracker.go, announce.go).
Tracker badle me aapko peers ke IP:Port ki list deta hai.
Ab tracker ka kaam khatam — aapka client seedha un peers se connect karke file download karta hai.
Jab download khatam hota hai (ya aap Ctrl+C dabate hain), aapka client tracker ko completed / stopped bata deta hai.


Ran search for tracker and bootstrap URLs
Analyzed torrentfile.go:L1-90
Analyzed magnet.go:L1-90

Code me **koi tracker URL hardcoded nahi hai** — trackers har torrent ya magnet link ke saath khud aate hain:

### 1. Trackers kahan se aate hain?
- **`.torrent` file se:** File ke andar jo `announce` aur `announce-list` fields hoti hain, client un saare tracker URLs ko read kar leta hai ([internal/torrent/torrentfile.go](file:///e:/multiThreading/internal/torrent/torrentfile.go#L158-L164)).
- **`magnet:` link se:** Magnet URI me jo `&tr=...` parameters hote hain, client unhe extract karta hai ([internal/magnet/magnet.go](file:///e:/multiThreading/internal/magnet/magnet.go#L54-L60)).

### 2. Kaunse Tracker Protocols implemented hain?
[internal/tracker/tracker.go](file:///e:/multiThreading/internal/tracker/tracker.go#L35-L41) me 3 schemes support hoti hain:
- **`http://`** aur **`https://`** ([internal/tracker/http.go](file:///e:/multiThreading/internal/tracker/http.go)) — BEP 3 HTTP/HTTPS trackers
- **`udp://`** ([internal/tracker/udp.go](file:///e:/multiThreading/internal/tracker/udp.go)) — BEP 15 UDP trackers

*(Note: `wss://` WebTorrent trackers supported nahi hain — agar kisi magnet link me woh hon to ignore/skip ho jaate hain.)*

### 3. Hardcoded kya hai? (DHT Bootstrap Nodes)
Trackers nahi, balke **DHT** network join karne ke liye 3 public bootstrap routers hardcoded hain ([internal/dht/dht.go](file:///e:/multiThreading/internal/dht/dht.go#L44-L48)):
- `router.bittorrent.com:6881`
- `dht.transmissionbt.com:6881`
- `router.utorrent.com:6881`


Ran search for tracker and bootstrap URLs
Analyzed torrentfile.go:L1-90
Analyzed magnet.go:L1-90



### 4. Magnet Link se Trackers kaise nikalte hain?

Yeh raha ek real example (Big Buck Bunny ka magnet link):

text
magnet:?xt=urn:btih:dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c&dn=Big+Buck+Bunny&tr=udp%3A%2F%2Ftracker.leechers-paradise.org%3A6969&tr=udp%3A%2F%2Ftracker.coppersurfer.tk%3A6969&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337&tr=udp%3A%2F%2Fexplodie.org%3A6969&tr=udp%3A%2F%2Ftracker.torrent.eu.org%3A451&tr=wss%3A%2F%2Ftracker.webtorrent.dev&tr=wss%3A%2F%2Ftracker.btorrent.xyz&tr=wss%3A%2F%2Ftracker.openwebtorrent.com

Is URL ko todein to har & ke baad ek part hota hai:

xt=urn:btih:dd8255... → Info Hash (file ki unique ID)
dn=Big+Buck+Bunny → Display Name (naam)
tr=... → Tracker URL! Jitni baar &tr= aaya hai, utne hi trackers hain (upar total 8 &tr= hain).

Jaise udp%3A%2F%2Ftracker.opentrackr.org%3A1337 decode ho kar ban jata hai:
udp://tracker.opentrackr.org:1337


### DHT KYA H?? AUR Q use kara h??

**DHT (Distributed Hash Table)** ek **decentralized phonebook** hai BitTorrent peers ke liye.

- **Normal Tracker:** Ek single shop/server hai jahan ja kar poochte ho *"iss torrent ka IP list do."* Agar wo server band ho, toh kuch nahi milega.
- **DHT (BEP 5):** Koi central server nahi. Saare BitTorrent users ek-doosre ko jaante hain. Tum kisi jaane-pehchane node (bootstrap node) se poochte ho *"iss `info_hash` ke peers kiske paas hain?"* — wo apni knowledge se seedha peers deta hai ya kisi aur qareeb node ka raasta batata hai.

### Yahan iss project mein kyun use kara hai?

1. **Trackerless magnet links:** Kuch magnet links mein koi tracker URL nahi hota — sirf `info_hash` hota hai. Unke peers sirf DHT se hi milte hain.
2. **Dead trackers ka backup:** Trackers aksar down ya unreachable hote hain. [main.go](file:///e:/multiThreading/main.go) mein `startDHTLookup()` background mein chalta hai, toh agar trackers se peers na milein (ya unke peers download complete na kar payein), toh DHT wale peers turant use ho jate hain.
3. **Fast metadata race:** Magnet download mein tracker peers aur DHT peers dono se parallel mein `ut_metadata` manga jata hai — jo pehle de de, download usi se start ho jata hai.


## DHT ka result kab use hota?

Ya jab trackers 0 peers dete (Asking the DHT for peers... print hota),
Ya jab tracker peers download complete na kar paate (The trackers' peers did not deliver the torrent print hota).