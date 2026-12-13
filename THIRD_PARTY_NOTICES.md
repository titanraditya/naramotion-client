# Third-Party Notices

Paket siap pakai Nara Motion ini memuat atau berinteroperasi dengan perangkat lunak dan aset pihak
ketiga berikut. Lisensi asli setiap komponen tetap berlaku. Teks lisensi lengkap ada di `LICENSES/`.

## SlimeVR Server (disertakan: `slimevr/slimevr.jar`)

- Sumber: https://github.com/SlimeVR/SlimeVR-Server (rilis v21.1.0)
- Lisensi: MIT OR Apache-2.0, Copyright (c) 2020 Eiren Rain and SlimeVR Contributors.
  Teks: `LICENSES/slimevr-server/`. Pustaka di dalam jar membawa lisensinya sendiri (`META-INF/` di
  dalam jar).
- Dipakai sebagai: program terpisah yang dijalankan **tanpa modifikasi** di laptop (headless). Nara
  Motion berkomunikasi dengannya lewat protokol SolarXR (WebSocket).
- Merek: "SlimeVR" adalah merek dagang SlimeVR B.V. Nara Motion bukan produk resmi SlimeVR; nama
  tersebut hanya dipakai secara deskriptif ("kompatibel dengan SlimeVR").

## SolarXR-Protocol (di-bundle di `app/`)

- Sumber: https://github.com/SlimeVR/SolarXR-Protocol (commit `00c38a6dc28070b30850a89c26b17928e56245d4`)
- Lisensi: MIT OR Apache-2.0, Copyright (c) 2022 Ryan Butler dan kontributor SolarXR/SlimeVR.
  Teks: `LICENSES/solarxr-protocol/`.
- Dipakai sebagai: kode TypeScript hasil generate FlatBuffers, tanpa modifikasi.

## SlimeVR Tracker Firmware

- Sumber: https://github.com/SlimeVR/SlimeVR-Tracker-ESP
- Tracker memakai firmware ini tanpa perubahan protokol. Firmware tidak disertakan di paket ini.

## MakeHuman (avatar di `app/web/avatar/`)

- Sumber: MakeHuman / MPFB 2 (https://github.com/makehumancommunity/mpfb2), v2.0.18
- Lisensi aset: **CC0 1.0**
- Dipakai sebagai: geometri tubuh, rig, dan bobot kulit avatar.

## Font Inter (huruf label aula, `app/web/aula/aula.glb`)

- Lisensi: **SIL Open Font License 1.1**, Copyright 2020 The Inter Project Authors
  (https://github.com/rsms/inter)
- Dipakai sebagai: bentuk huruf yang sudah dikonversi menjadi mesh. File font tidak disertakan.

## Rekaman gerak dan musik

Rekaman gerak tari referensi dan musik pengiring **tidak** disertakan di paket ini (folder `rekaman/`
dan `audio/` kosong). Rekaman referensi dibuat dari video pihak ketiga yang hak ciptanya tetap milik
pemiliknya.

## Paket npm yang di-bundle di `app/`

| Paket | Versi | Lisensi |
|---|---|---|
| @peculiar/asn1-cms | 2.11.1 | MIT |
| @peculiar/asn1-csr | 2.11.1 | MIT |
| @peculiar/asn1-ecc | 2.11.1 | MIT |
| @peculiar/asn1-pfx | 2.11.1 | MIT |
| @peculiar/asn1-pkcs8 | 2.11.1 | MIT |
| @peculiar/asn1-pkcs9 | 2.11.1 | MIT |
| @peculiar/asn1-rsa | 2.11.1 | MIT |
| @peculiar/asn1-schema | 2.11.1 | MIT |
| @peculiar/asn1-x509 | 2.11.1 | MIT |
| @peculiar/asn1-x509-attr | 2.11.1 | MIT |
| @peculiar/utils | 2.0.3 | MIT |
| @peculiar/x509 | 1.14.3 | MIT |
| asn1js | 3.1.0 | BSD-3-Clause |
| flatbuffers | 22.10.26 | lihat LICENSES/npm/flatbuffers |
| pvtsutils | 1.3.6 | MIT |
| pvutils | 1.2.0 | MIT |
| reflect-metadata | 0.2.2 | Apache-2.0 |
| selfsigned | 5.5.0 | MIT |
| three | 0.187.0 | MIT |
| tslib | 2.9.1 | 0BSD |
| tsyringe | 4.10.0 | MIT |
| tslib | 1.14.1 | 0BSD |
| ws | 8.23.0 | MIT |

Teks lisensi: `LICENSES/npm/`.
