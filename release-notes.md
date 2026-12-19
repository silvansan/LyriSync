Faster sync and a modern UI

- Next slide reaches vMix and OBS in about 20 ms instead of about 145 ms (measured with a simulated OpenLP, vMix and OBS)
- New song shows sooner: OpenLP is checked every 40 ms after a song change
- One OBS connection stays open instead of reconnecting on every slide
- vMix and OBS, and every vMix input, are updated in parallel
- Fixed: clicking quickly through slides could miss the last slide
- Each connection shows the time from OpenLP to your outputs (⚡ ms)
- New UI with dark, light and system themes
- Settings from 3.4 load unchanged
