# Nara Motion

Game VR tari berbasis web. Pemain memakai Meta Quest dan tracker di tubuh; avatarnya ikut bergerak,
bisa menonton dan belajar tari Nusantara bersama "guru" virtual, dan menjelajah museum budaya. Laptop menjadi pusatnya: menyalakan WiFi untuk tracker dan
Quest, menjalankan aplikasi, dan menampilkan tampilan penonton ke proyektor.

Semua berjalan **tanpa internet**. Internet hanya dibutuhkan sekali, saat memasang Node.js dan Java.

---

## 1. Yang dibutuhkan

| Perangkat | Keterangan |
|---|---|
| Laptop | Linux (Ubuntu/Debian) atau Windows 10/11, dengan WiFi |
| Meta Quest | Quest 2/3/Pro, memakai Quest Browser bawaan. Tidak perlu memasang apa pun |
| Tracker Nara Motion | Sudah diatur WiFi-nya oleh tim Nara Motion |
| Proyektor/TV | Opsional, untuk tampilan penonton |

## 2. Persiapan (sekali saja, butuh internet)

Pasang **Node.js 20 atau lebih baru** dan **Java 17 atau lebih baru**.

**Windows**
1. Node.js: unduh versi **LTS** dari nodejs.org, lalu pasang dengan pilihan bawaan.
2. Java: unduh **Eclipse Temurin JRE 17** (atau lebih baru) dari adoptium.net. Saat memasang,
   aktifkan pilihan *Set JAVA_HOME* dan *Add to PATH*.

**Linux (Ubuntu/Debian)**
```bash
sudo apt install nodejs openjdk-17-jre-headless
node --version     # harus v20 atau lebih baru
```
Kalau versi Node.js dari `apt` lebih lama dari 20, pasang dari nodejs.org atau NodeSource.

Setelah itu, salin folder ini ke laptop. Tidak perlu `npm install`; semua sudah siap pakai.

**Isi nama dan password WiFi hotspot** di `config.json` (bagian `"hotspot"`). Isinya **harus sama**
dengan WiFi yang diatur di tracker. Nilainya bisa ditanyakan ke tim Nara Motion.

## 3. Menyalakan

**Windows:** klik dua kali **`Mulai Nara Motion.cmd`**.

**Linux:** buka terminal di folder ini, lalu jalankan:
```bash
./naramotion start
```

Setelah beberapa detik muncul daftar alamat, misalnya:

```
✓ Nara Motion berjalan.

  Buka alamat berikut:
    Quest (headset VR)   : https://10.42.0.1:8443
    Laptop (operator)    : http://localhost:8080/operator
    Proyektor (penonton) : http://localhost:8080/spectator
```

Pertama kali dijalankan di Windows, akan muncul jendela **Windows Defender Firewall** untuk
"Node.js" dan "Java". Klik **Allow access** pada keduanya. Kalau tidak, Quest dan tracker tidak
bisa tersambung.

### Urutan di hari demo

1. **Nyalakan hotspot laptop**
   - Linux: `./naramotion hotspot`
   - Windows: *Settings → Network & internet → Mobile hotspot*. Atur nama dan password sesuai
     `config.json`, pilih band **2.4 GHz**, lalu nyalakan.
2. **Jalankan Nara Motion** (lihat di atas).
3. **Nyalakan tracker.** Tunggu sampai semuanya tersambung. Cek dari halaman operator atau dengan
   `./naramotion tracker` (Windows: `naramotion tracker`).
4. **Quest:** sambungkan ke WiFi hotspot laptop, buka Quest Browser, lalu ketik alamat *Quest*
   yang tampil. Pertama kali akan muncul peringatan keamanan: pilih **Advanced → Proceed**. Ini
   normal karena sertifikatnya dibuat sendiri oleh laptop. Simpan alamat ini sebagai bookmark.
5. **Laptop:** buka alamat *operator* di browser. Dari sini Anda bisa melihat status Quest dan
   tracker, menjalankan kalibrasi, memilih kegiatan, dan membuka tampilan penonton untuk proyektor
   (pindahkan jendelanya ke proyektor, lalu tekan **F** untuk layar penuh).
6. **Pemain** memakai Quest, menekan **Masuk VR**, berdiri tegak dengan tangan lurus di samping,
   lalu **kalibrasi** (pelatuk controller, atau tombol *Kalibrasi* di halaman operator).

Di dalam VR, tombol **B** atau **Y** membuka menu: Jelajah Museum, Tonton Tari, Belajar Tari,
Menari Bebas, Rekam Gerakan, Kalibrasi, dan Pengaturan. Tarian yang tersedia: Pendet, Piring, Saman,
Remo, dan Gambyong.

**Kamera proyektor.** Sudut kamera tampilan penonton bisa dipilih dari halaman operator (kartu
*Tampilan penonton*) atau tombol **1–5** di jendela penonton: Depan, Samping, Serong, Berputar, dan
**Mata pemain**. *Mata pemain* menampilkan apa yang dilihat pemain di headset: aula, cermin, menu VR
beserta sinar controller, pesan di layar, Jelajah Museum, Tonton Tari, dan guru Belajar Tari. Tampilan
ini digambar ulang oleh laptop dari posisi kepala pemain (bukan video), jadi Quest tidak terbebani.
Bila Quest Browser masih membuka versi lama, muat ulang halamannya dulu.

## 4. Mematikan

- **Windows:** klik dua kali **`Hentikan Nara Motion.cmd`**
- **Linux:** `./naramotion stop` (dan `./naramotion hotspot off` bila perlu)

## 5. Daftar perintah

Di Windows, tulis `naramotion` tanpa `./` (dari Command Prompt di folder ini).

| Perintah | Fungsi |
|---|---|
| `./naramotion start` | Nyalakan semua, lalu tampilkan alamat |
| `./naramotion stop` | Matikan semua |
| `./naramotion restart` | Matikan lalu nyalakan lagi |
| `./naramotion status` | Cek apa saja yang berjalan |
| `./naramotion tracker` | Daftar tracker yang tersambung (ID, bagian tubuh, baterai) |
| `./naramotion tracker 1.0=CHEST 2.0=HIP` | Tetapkan bagian tubuh tracker (lihat `--help`) |
| `./naramotion izinkan` | Tampilkan tracker baru yang belum dikenal |
| `./naramotion izinkan AA:BB:CC:DD:EE:FF` | Setujui tracker baru tersebut |
| `./naramotion hotspot` / `hotspot off` | Nyalakan / matikan hotspot (Linux) |
| `./naramotion log` | Lihat log server web (`log tracking` untuk server tracking) |

Pengaturan bagian tubuh tracker disimpan di laptop (`slimevr/vrconfig.yml`), jadi cukup diatur sekali.

## 6. Rekaman tari dan musik

Rekaman gerak guru (`.json`) dan musik pengiring (`.ogg`) untuk semua tari **sudah disertakan**
di folder `rekaman/` dan `audio/`. Jangan mengganti nama file-nya. Daftar nama file ada di
`BACA-SAYA.txt` di masing-masing folder.

Rekaman dari menu *Rekam Gerakan* juga tersimpan di `rekaman/`.

## 7. Kalau ada masalah

| Gejala | Yang dicoba |
|---|---|
| "Node.js belum terpasang" / "Java belum terpasang" | Pasang sesuai bagian 2, lalu tutup dan buka lagi terminal |
| "Port 8080/8443 sedang dipakai" | Ada program lain di port itu. Matikan programnya, atau ganti `httpPort`/`httpsPort` di `config.json` |
| Quest tidak bisa membuka alamat | Quest harus tersambung ke hotspot laptop. Cek `./naramotion status`. Di Windows, pastikan firewall mengizinkan Node.js |
| Ada tanda "IP … belum ada di laptop ini" | Hotspot belum menyala. Nyalakan, lalu `./naramotion restart` |
| Quest meminta "Proceed" lagi | Normal setelah alamat IP laptop berubah. Pilih **Advanced → Proceed** |
| Tombol "Masuk VR" tidak muncul | Pastikan alamat diawali `https://`, bukan `http://` |
| Tracker tidak muncul | Tracker harus terhubung ke WiFi yang sama (cek `config.json` → `hotspot`). Di Windows, izinkan Java di firewall. Coba `./naramotion izinkan` |
| Avatar miring atau arahnya salah | Ulangi kalibrasi: berdiri tegak, tangan lurus ke bawah, menghadap depan |
| Hal lain | Lihat `./naramotion log` dan `./naramotion log tracking`, lalu kirim isi folder `logs/` ke tim Nara Motion |

## 8. Pengaturan (`config.json`)

| Kunci | Bawaan | Keterangan |
|---|---|---|
| `hotspotIp` | `auto` | IP laptop yang dibuka Quest. `auto` memilih sendiri (Linux `10.42.0.1`, Windows `192.168.137.1`) |
| `httpPort` / `httpsPort` | `8080` / `8443` | Port server web |
| `hotspot.ssid` / `hotspot.password` | (isi) | WiFi untuk tracker dan Quest |
| `hotspot.nyalakanOtomatis` | `false` | Linux: `true` = hotspot dinyalakan otomatis saat `start` |
| `java` | (kosong) | Path `java` tertentu, bila Java tidak terdeteksi otomatis |

Kunci lainnya adalah lokasi folder; biarkan apa adanya.

**Tanpa memasang Node.js/Java (opsional):** salin Node.js portabel ke `runtime/node/` dan Java (JRE)
portabel ke `runtime/java/`. Launcher memakainya lebih dulu daripada yang terpasang di sistem.

## Lisensi dan atribusi

Paket ini memuat perangkat lunak pihak ketiga, termasuk server tracking yang kompatibel dengan
SlimeVR (MIT OR Apache-2.0), yang disertakan tanpa modifikasi. Rincian ada di
`THIRD_PARTY_NOTICES.md`, dan teks lisensinya di folder `LICENSES/`. Nara Motion bukan produk resmi
SlimeVR.

Versi paket: lihat `VERSI.txt`.
