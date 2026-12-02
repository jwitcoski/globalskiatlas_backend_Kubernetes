# Planet workhorses (9010, 3070, homeserver)

Three LAN boxes update OSM from a **shared planet PBF** on 9010. Public Overpass and MapLark are not used.

| Box | IP | Role |
| --- | --- | --- |
| OptiPlex 9010 | `192.168.68.40` | Planet disk, NFS server, leader, one worker |
| homeserver | `192.168.68.58` | Worker (was LocalAI; experiment ended) |
| OptiPlex 3070 | `192.168.68.59` | Worker (was LocalAI; experiment ended) |

## Disk layout on 9010 (1 TB)

```
/mnt/ski-data/osm/planet.osm.pbf   # hosted on 9010; NFS ro to the other boxes
/mnt/ski-data/osm/planet.ready
/mnt/ski-data/output/              # finished region data (NFS rw)
# Region cuts are local scratch on the processor and are deleted after the pipeline.
```

Each processor (9010, 3070, homeserver) runs the same worker: claim a `regions.yaml` row, `osmium extract` that polygon from the shared planet onto **local scratch**, run the 11-step pipeline into `DATA_ROOT/<region>/` on 9010, **delete the cut**. Missing Geofabrik `.poly` files are skipped.

9010 only hosts the planet (NFS ro) and the finished output (NFS rw). It can also run one worker. Region PBFs are not kept on 9010.

Scratch stays local: `/tmp/one_resort` on each box.

## First planet download

9010’s 931 GB disk currently has a ~100 GB root LV. Grow it (or add a second LV) before storing the planet, e.g. `sudo lvextend -l +100%FREE ubuntu-vg/ubuntu-lv && sudo resize2fs /dev/ubuntu-vg/ubuntu-lv`, then use `/mnt/ski-data` on that filesystem (or a dedicated LV mounted there).

On 9010, after the 1 TB volume is mounted at `/mnt/ski-data`:

```bash
sudo mkdir -p /mnt/ski-data/osm /mnt/ski-data/output
sudo chown -R lola:lola /mnt/ski-data
# torrent or:
OSM_DIR=/mnt/ski-data/osm bash scripts/workhorses/update_planet.sh
```

`update_planet.sh` removes `planet.ready` while it runs so workers wait. After a successful refresh it writes the marker and a `winter_sports.osm.pbf` index for discovery.

Weekly timer (copy units, fix `ExecStart` path):

```bash
sudo cp scripts/workhorses/planet-update.service scripts/workhorses/planet-update.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now planet-update.timer
```

Needs `osmium-tool` and `pyosmium` (`pip install osmium` or distro packages).

## NFS

9010 `/etc/exports` — see `scripts/workhorses/exports.example`. Then `sudo exportfs -ra`.

3070 and homeserver `/etc/fstab` — see `scripts/workhorses/fstab.clients.example`. Then:

```bash
sudo mkdir -p /mnt/ski-osm /mnt/ski-output
sudo mount -a
```

## Compose

Build once per box: `docker build -f Dockerfile.aws -t globalskiatlas-pipeline .`

On **9010**:

```bash
export SKI_DATA=/mnt/ski-data/output PLANET_DIR=/mnt/ski-data/osm
docker compose -f docker-compose.workhorses.yml up -d leader worker discover
```

On **3070** and **homeserver**:

```bash
export SKI_DATA=/mnt/ski-output PLANET_DIR=/mnt/ski-osm
docker compose -f docker-compose.workhorses.yml up -d worker
```

Env: `ACTION=leader|worker|discover`, `DATA_ROOT=/data`, `PLANET_PBF=/osm/planet.osm.pbf`.

Phases (queue order only): north-america → europe → asia/china → asia/japan → rest. Config: `config/update_phases.yaml`.

Status: `$SKI_DATA/resort-jobs/status.json` (`phase`, `nextRegion`, counts).

## Stop LocalAI / Ollama

On 3070 and homeserver:

```bash
systemctl --user stop ollama 2>/dev/null || true
sudo systemctl stop ollama 2>/dev/null || true
pkill -f 'run_state.sh|ollama serve|resort_copy' || true
```

Do not start those services at boot. Disk used by models can be freed for `/tmp/one_resort`.

## Emergency remote OSM

Unset in production. `ALLOW_REMOTE_OSM=1` re-enables Overpass/MapLark in `run_one_resort.py` for a laptop without a planet file.
