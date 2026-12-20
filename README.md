# 🎶 LyriSync

**OpenLP or Yehosef's Songs → vMix / OBS lyric sync (real-time)**

LyriSync is a lightweight desktop app that sends **live lyrics from OpenLP or from Yehosef's Songs** directly to **vMix titles** and **OBS text sources** — instantly.

---

## ⚡ Why

No more:
- Screen capture
- Browser inputs
- Laggy overlays

Just clean text → directly into your production.

---

## 🚀 Features

- Real-time sync from OpenLP
- Works with **vMix** and **OBS**
- Multiple connections (mix setups freely)
- Multiple outputs per connection
- Ultra-fast (WebSocket + smart updates)
- No plugins required

---

## 🧩 How it works

OpenLP → LyriSync → vMix / OBS

- Listens to OpenLP live slide changes
- Sends text only when it changes
- Keeps everything in sync automatically

---

## ▶️ Quick Start

1. Download the latest release  
2. Run `LyriSync.exe`  
3. Configure:
   - OpenLP IP
   - vMix API (`http://localhost:8088/api`)
   - OBS WebSocket (port `4455`)

Done.

---

## 🛠 Use cases

- Lyrics → livestream lower thirds  
- Lyrics → projector + stream  
- Scripture overlays  
- Multilingual outputs  

---

## ⚡ What's new in 3.6

- **Yehosef's Songs as the source.** Pick *Words from: Yehosef's Songs* on a connection, enter the songbook's
  address and press *Pair this PC*. An admin enters the code on the songbook (Outputs → Live feed devices),
  and the PC gets its own key. The key only travels over HTTPS and stays on this PC.
- The words arrive as soon as the operator changes the slide (the songbook holds the request open until
  something changes), and go to the same vMix inputs and OBS sources as before.
- New content kinds: **section** (Verse 1, Chorus …), **second** (the second language) and **next** (the next
  slide, for a confidence monitor).
- **Prev / Next / Blank** buttons when the songbook lets this PC control the slides.
- The songbook can limit the feed to service times and your church's IP address; outside those the outputs stay empty.

![LyriSync 3.6](Screeshots/LyriSync%203.6.png)

## ⚡ What's new in 3.5

- **Much faster:** next slide reaches vMix and OBS in about 20 ms instead of about 145 ms, and a new song in about 190 ms instead of about 360 ms (measured with a simulated OpenLP, vMix and OBS on one PC).
- One OBS connection stays open instead of reconnecting on every slide.
- vMix and OBS (and every vMix input) are updated in parallel.
- Fast clicks no longer lose the last slide.
- `localhost` is sent to `127.0.0.1`, which avoids a Windows IPv6 delay.
- Each connection shows the time from OpenLP to your outputs (⚡ ms).
- New modern UI with dark, light and system themes.

![LyriSync 3.5](Screeshots/LyriSync%203.5.png)

---

## 📦 Build (optional)

```bash
pip install -r requirements.txt pyinstaller
pyinstaller --noconfirm --onefile --windowed --icon LyriSync3.ico --collect-data customtkinter LyriSync3-6.py
```
