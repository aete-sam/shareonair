# ShareOnAir

Share text and files with every device on the same Wi-Fi / Ethernet network.
No codes, no links, no accounts: open the site, then upload or download.

- Text sharing: Save, Copy, Clear, with live updates on every device
- Files: **200 MB per network or room** (one file can use all of it), any number of files, with drag-and-drop, paste and progress bars
- **Download all** button: every shared file in one ZIP
- **Direct sharing** for big files on Same Wi-Fi: files too big for the server go straight from the sender's device (up to 2 GB)
- **Private rooms** (`/private`): share with anyone, on any network, using a 6-character code or a link (`/private?room=CODE`)
- Live "devices online" count (Server-Sent Events)
- Everything auto-deletes after 1 hour
- No dependencies: only Node.js 18+

## Pages
| Address | Page |
|---|---|
| `/` | Home: sharing with devices on the same network |
| `/private` | Private room: create or join a room, then share in it (same page as Home, in room mode) |
| `/about` | About |
| `/contact` | Contact. **Replace `hello@example.com` in `public/contact.html` with your real address** |

Old room links (`/?room=CODE`) are forwarded to `/private?room=CODE`. The header and menu are repeated in
`index.html`, `about.html` and `contact.html`, so change all three if you edit them.

## How "same network" works
The server groups visitors by **public IP address**. Every device behind one router
shares one public IPv4, so they land in the same space. IPv6 devices are grouped by their
/64 network prefix. If you run the server inside your own LAN, all private-IP devices share one space.

## Direct sharing (Same Wi-Fi only)
Files too big for the server (over `MAX_FILE_MB`, or more than the network's space left) stay on the sender's device.
After a pop-up, they're listed for everyone on the network and downloaded straight from the sender with WebRTC,
encrypted, so they never use the server's storage or data. The server only passes the short messages the browsers
need to find each other. Browsers use Google's public STUN server (`stun.l.google.com`) to help them connect.
- The sender must keep the page open and the device awake. The page asks the device to keep its screen on and
  warns before closing. About 20 seconds after the sender leaves, their files disappear from the list.
- Chrome and Edge on computers save straight to disk. Other browsers, including all phones, keep the file in
  memory until it's complete.
- Some networks (public, office, school, guest Wi-Fi) block devices from connecting to each other. Downloads
  then fail with a message.
- Not available in private rooms yet.

## Private rooms
Anyone who has a room's code can join it from any network. Codes are 6 characters from an alphabet without
look-alikes (no 0/O or 1/I), so there are about a billion of them. To stop guessing, a network that tries 20 wrong
codes is paused for 15 minutes, and each network can create up to 30 rooms an hour. An empty room closes when it
hasn't been used for `TTL_HOURS`. Like everything else, rooms are lost when the server restarts.

## Run locally
```bash
node server.js        # or: npm start
# open http://localhost:3000, or http://<your-PC-LAN-IP>:3000 from your phone
```

## Deploy (so it works like airforshare.com)
It needs a host that runs a real Node server. Serverless hosts like Vercel or Netlify won't work,
because they cap request bodies at a few MB.

**Render (free):** push this folder to GitHub → New → Web Service → Build command: *(blank)* →
Start command: `node server.js`. Done.
Railway, Fly.io, Koyeb or any VPS work the same way.

If you put **Nginx** in front, add `client_max_body_size 60m;` and `proxy_buffering off;`.
On **Cloudflare**, the Free and Pro plans block uploads over 100 MB. Render isn't limited that way: a 150 MB upload went through fine.

## Settings (environment variables)
| Variable | Default | Meaning |
|---|---|---|
| `PORT` | 3000 | Port to listen on |
| `MAX_FILE_MB` | same as `MAX_ROOM_MB` | Max size per file. By default a file can use all of the network's or room's space |
| `MAX_ROOM_MB` | 200 | Total storage per network |
| `MAX_TOTAL_MB` | 2048 | Total storage for the whole server, across all networks. Keep it below your host's free disk space |
| `MAX_UPLOADS_TOTAL` | 20 | Simultaneous uploads for the whole server. Extra uploads wait and retry automatically |
| `TTL_HOURS` | 1 | Auto-delete after (hours) |
| `MAX_DIRECT_MB` | 2048 | Largest file sent directly between devices |
| `MAX_PRIVATE_ROOMS` | 5000 | Private rooms open at once, across the whole server |
| `TRUST_PROXY` | 1 | Read real IP from `X-Forwarded-For`. Set to `0` if exposed directly with no proxy |

## Files
- `server.js`: HTTP server, network grouping, uploads, downloads, live updates, expiry
- `public/index.html`: the sharing page (Home and Private room)
- `public/about.html`, `public/contact.html`: About and Contact pages
- `public/assets/site.css`, `public/assets/site.js`: shared by every page (colours, header, menu, buttons, light / dark)
