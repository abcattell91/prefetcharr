# prefetcharr

Have [Sonarr][sonarr] automatically fetch the next episodes of the show you’re
watching on [Jellyfin][jellyfin]/[Emby][emby]/[Plex][plex].

## Details

_prefetcharr_ periodically polls your media server for active playback sessions
of TV shows.
It then checks whether a configured number of successive episodes is available.
If there are episodes missing, it asks _Sonarr_ to search for them.
Depending on the configuration, it searches the missing episodes individually or
tries to fetch all seasons that contain them.
If there are no more seasons left, the series is monitored for new seasons
instead.

A search does not guarantee an episode actually turns up — a release may be
unobtainable, or the download may fail.  
While you keep watching a series, _prefetcharr_ therefore re-checks whether the
episodes it searched for have a file yet, and searches again for those that do
not.  
Episodes _Sonarr_ is currently downloading are left alone.

## Build and install

To install, first ensure Rust is installed on your system by following the
instructions at [Install Rust][rust], then run:
```
cargo install --git https://github.com/p-hueber/prefetcharr
```

Or with docker compose:
```yml
services:
  prefetcharr:
    image: phueber/prefetcharr:latest
    container_name: prefetcharr
    user: 1000:1000
    environment:
      - |
        PREFETCHARR_CONFIG=
        # Start of the configuration in TOML format.
       
        interval = 900           # Polling interval in seconds
        log_dir = "/log"         # Logging directory
        log_level = "Debug"      # `Trace`, `Debug`, `Info`, `Warn` or `Error`
        prefetch_num = 2         # Number of episodes to make available in advance
        request_seasons = true   # Always request full seasons to prefer season packs
        append_to_queue = false  # Experimental: Append upcoming episodes to the player's active queue.
                                 # Not supported by all clients. Not compatible with Tautulli.
        retry_unavailable = true # Search again for prefetched episodes that never turned up
        retry_interval = 1800    # Minimum seconds between two searches for the same episode
        sweep_seasons = false    # Also bulk-search seasons other than the one being watched.
                                 # Downloads the whole series over time — see below.
        sweep_cooldown = 86400   # Minimum seconds before sweeping the same season again
        connection_retries = 6   # Number of retries for the initial connection probing
        dry_run = false          # Optional: Log every change to Sonarr instead of applying it

        [media_server]
        type = "Jellyfin"                       # `Jellyfin`, `Emby`, `Plex` or `Tautulli`
        url = "http://example.com/jellyfin"     # Jellyfin/Emby/Plex/Tautulli baseurl
        api_key = "<YOUR KEY HERE>"             # Jellyfin/Emby/Tautulli API key or plex server token
        # users = [ "John", "12345", "Axel F" ] # Optional: Only monitor sessions for specific user IDs or names
        # libraries = [ "TV Shows", "Anime" ]   # Optional: Only monitor sessions for specific libraries

        [[sonarr]]
        # name = "tv"                     # Optional: Name used to tell instances apart in the logs
        url = "http://example.com/sonarr" # Sonarr baseurl
        api_key = "<YOUR KEY HERE>"       # Sonarr API key
        # exclude_tag = "no_prefetch"     # Optional: Exclude series by tag
        # libraries = [ "TV Shows" ]      # Optional: Only handle sessions from these libraries

        # Optional: Upgrade the quality of upcoming episodes for specific users.
        # See "Per-user quality boost" below.
        #   [[sonarr.boost]]
        #   users = [ "John", "12345" ]      # User IDs or names this rule applies to
        #   quality_profile = "HQ-1080p"     # Sonarr quality profile to switch the series to
        #   prefetch_num = 5                 # Optional: Episodes to upgrade in advance
        #   tag = "prefetcharr-boosted"      # Optional: Tag applied to boosted series
        #   search_cooldown = 43200          # Optional: Don't search an episode again within this many seconds
        #   restore_after = 7200             # Optional: Switch back to the previous profile once nobody has
        #                                    # watched the series for this many seconds. See below.
        #   restore_profile = "WEB-1080p"    # Optional: Profile to restore when the previous one is unknown

        # Optional: Further Sonarr instances, e.g. a dedicated anime one.
        # [[sonarr]]
        # name = "anime"
        # url = "http://example.com/sonarr-anime"
        # api_key = "<YOUR KEY HERE>"
        # libraries = [ "Anime" ]

    volumes:
      - /path/to/log/dir:/log
      # Keep the config in a file instead of PREFETCHARR_CONFIG
      # - /path/to/config.toml:/config

```

## Configuration

The configuration is written in [TOML][toml] format. When running `prefetcharr`
directly, you can pass the path of the configuration file using the `--config`
command-line flag. For the Docker container, provide the entire configuration
via the `PREFETCHARR_CONFIG` environment variable.
A complete example can be found in the installation instructions for
`docker-compose` above.

### API keys

_prefetcharr_ needs two different API keys to do its job.

#### `sonarr.api_key`

Go to `Settings` -> `General` -> `Security` and copy the API key.

#### `media_server.api_key`

The key to use and how to obtain it differs on the type of media server you use:

#### Jellyfin

Log in as an administrator and go to `Administration` -> `Dashboard` ->
`Advanced` -> `Api Keys`. Add a new key or use an existing one.

#### Emby

Log in as an administrator, click on the gear on the top right and go to
`Advanced` -> `Api Keys`. Add a new key or use an existing one.

#### Plex

You need to [extract the server token][plex-token] from a configuration file and
use it as the API key.

#### Plex via Tautulli

Log in and go to `Settings` -> `Web Interface` -> API. Copy the key and make
sure `Enable API` is ticked.


### Multiple Sonarr instances

Configure one `[[sonarr]]` table per instance. When a session starts,
_prefetcharr_ looks for the series on every instance that serves the session's
library and uses the first one that has it.

Give an instance a `libraries` list to route sessions explicitly — for example a
`TV Shows` library to your main Sonarr and an `Anime` library to a dedicated
one. An instance without `libraries` accepts sessions from any library. Note
that `media_server.libraries`, if set, still filters sessions before routing, so
every library you want handled has to be listed there too.

A single `[sonarr]` table remains valid and behaves exactly as before.

### Per-user quality boost

By default _prefetcharr_ only fetches episodes that are missing entirely. A
`[[sonarr.boost]]` rule extends that for the users it names: when one of them
starts watching, the series is switched to the configured quality profile,
tagged, and the next `prefetch_num` episodes are searched individually —
including episodes that are already on disk, so they get *upgraded* rather than
just fetched. Everyone else keeps the default behaviour.

Points worth knowing before enabling it:

- **The profile must allow upgrades.** In _Sonarr_, the quality profile needs
  `Upgrades Allowed` ticked and a cutoff above what your library normally holds.
  Otherwise Sonarr decides existing files are already good enough and nothing
  happens. _prefetcharr_ logs a warning if the profile has upgrades disabled.
- **Custom format score is a separate cutoff.** `Upgrade Until Custom Format
  Score` is independent of the quality cutoff, so an episode can be
  quality-cutoff-met and still far below the target. With a
  [TRaSH][custom-format]/Recyclarr profile this is usually what actually drives
  the upgrades.
- **Reverting is manual unless you enable `restore_after`.** Boosted series are
  tagged (`prefetcharr-boosted` by default, created in Sonarr if missing). To
  undo a boost by hand, filter by that tag in Sonarr's series editor and change
  the profile back in bulk. To have _prefetcharr_ do it once you have watched
  the episodes, see [Restoring boosted series](#restoring-boosted-series).
- **The profile applies to the whole series, for everyone.** Sonarr quality
  profiles are per series, so a boost also affects other users watching it, and
  Sonarr will upgrade the rest of that series on its own schedule.
- **Boosted series are never season-searched.** Sonarr replaces files in place
  when upgrading, and a season pack covers the episode currently being streamed.
  Once a series carries the boost tag, _prefetcharr_ searches individual
  episodes for it even with `request_seasons = true`.
- **Mind your indexer budget.** Each playback event costs up to `prefetch_num`
  searches. Episodes that are already at the target quality, already in the
  download queue, not yet aired, or searched within `search_cooldown` are
  skipped, which keeps repeat triggers cheap.

Set `dry_run = true` to see exactly what a rule would do — every change to
Sonarr is logged and none is applied.

### Restoring boosted series

With `restore_after` set on a boost rule, a boost no longer lasts forever. Once
you have watched the boosted episodes, _prefetcharr_ switches the series back
to the quality profile it had before and has _Sonarr_ fetch those episodes again
at that quality, so the larger files do not stay in your library. When every
episode you finished is back, the boost tag is removed.

How it plays out:

1. **On boosting**, the profile the series is leaving is recorded in a second
   tag, e.g. `prefetcharr-restore-4-web-1080p` (profile ID 4, named
   `WEB-1080p`).
2. **While anybody watches the series**, nothing is restored. A quality profile
   belongs to the whole series in _Sonarr_, and the episodes ahead of you still
   need the boosted one.
3. **Once nobody has watched it for `restore_after` seconds**, the series is
   switched back to the recorded profile. Every episode you have *finished*
   whose file that profile does not allow is then searched again, one search
   per episode. An episode counts as finished once you start a later one. The
   episode you stopped on is left for next time: there is no telling whether
   you got to its end.
4. **When none of those episodes holds a boosted file any more**, both tags are
   removed. Searches that come up empty are repeated at most once per
   `search_cooldown`, with a warning after three attempts.

#### Required: let Sonarr replace the boosted quality

_Sonarr_ never replaces a file with one it ranks lower. Out of the box a 1080p
profile still ranks `Remux-1080p` or `2160p` above its own qualities, even
though it does not allow them, so a search under the restored profile finds
nothing worth grabbing and the boosted file stays.

Fix this once in `Settings` → `Profiles`: in the profile you restore to, drag
every quality your boost profile adds *below that profile's cutoff* in the
quality list. They stay unticked. _Sonarr_ then treats a boosted file as below
the cutoff and replaces it with a release the profile allows, through its
normal upgrade logic. No file is deleted before its replacement is imported.

_prefetcharr_ checks this for every episode it is about to restore. If _Sonarr_
would not replace the file, it logs which quality to move below which cutoff,
skips the search, and keeps the series tagged. It picks the series up again on
its own once the profile is fixed.

Note that the change applies to every series on that profile: any file of a
quality you moved down becomes something _Sonarr_ will replace when it comes
across a suitable release.

#### Good to know

- **Only finished episodes are restored.** The boosted episodes still ahead of
  you keep their quality for next time. As finishing an episode means starting
  the next one, the final episode of a series stays boosted.
- **With several boosted viewers**, only what all of them have finished is
  restored.
- **Only files the previous profile does not allow count as boosted.** A boost
  that differs only in custom format scores, with the same qualities allowed,
  is not undone.
- **Coming back mid-restore** boosts the series again. A restore download still
  in flight may then be refused on import, because under the boosted profile it
  is not an upgrade. The episode is restored again next time.
- **What you watched is kept in memory.** After a restart, a series is restored
  only after it has been watched again. Series boosted before `restore_after`
  was enabled have no recorded profile: set `restore_profile` to restore them,
  or switch them back by hand.
- **Sessions _prefetcharr_ does not see**, e.g. users excluded by
  `media_server.users`, do not hold a restore off.
- `restore_after` is never shorter than two polling intervals plus a minute:
  a session missing from a single poll does not mean you stopped watching.

Set `dry_run = true` to see the profile switch and the searches without
applying them.

### Retrying unavailable episodes

`retry_unavailable` re-searches episodes that were requested but never turned
up. Retries happen only while the series is still being watched, and at most
once per `retry_interval` per episode, so indexers are not hammered on behalf of
a release that does not exist.

If you stop watching while episodes are still missing, _prefetcharr_ forgets
that it handled that episode, so playing it again another day starts a fresh
prefetch rather than being skipped as already done.

Set `retry_unavailable = false` to keep the original behaviour of searching
exactly once and leaving everything else to _Sonarr_.

### Sweeping other seasons

By default _prefetcharr_ only searches the next few episodes, one search per
episode. On a long show that is a lot of indexer requests for what a single
season search would cover.

`sweep_seasons = true` adds a bulk pass: after the targeted search for the
episodes you are about to watch, whole seasons *other than the one you are
watching* are searched in one request each.

- **The season being watched is never swept.** Sonarr replaces files in place
  when upgrading, and a season pack covers the episode playing right now — a
  pack for the current season could swap the file out mid-playback. This is the
  same reason boosted series are never season-searched.
- **Seasons already covered by the prefetch window are skipped**, so the sweep
  does not compete with the search for episodes you are about to watch.
- **Only fully aired seasons with something missing are swept**, and each at
  most once per `sweep_cooldown`, judged from Sonarr's own `lastSearchTime`.
- **This downloads the whole series over time.** That is the opposite of
  fetching on demand, so it is off by default. On a boosted series a season
  pack will also replace existing files in that season as an upgrade. Mind your
  disk and your bandwidth.

### Upgrading pilots

If you want to store pilot episodes only, _prefetcharr_ can fetch the first
season for you on demand.  
This method works well for individual episodes but may encounter issues with
season packs.  
For this to function in _Sonarr_, grabbing the season pack must be considered
an upgrade of the pilot episode.
This can be achieved through a [custom format][custom-format].
[Import][format-import] the custom format and
[configure a quality profile][quality-profile] to prefer it.

## How to use

### Host installation

If you installed _prefetcharr_ through `cargo`, you can get a description of the
command-line interface by running `prefetcharr --help`.

### Docker installation

Users utilizing Docker only need to start the container, e.g. using `docker
compose up -d prefetcharr`.
Once the container is running, you may want to check the logs for errors. You
can do so by either calling `docker logs prefetcharr` or by checking the logging
directory you configured.


[sonarr]: <https://sonarr.tv>
[jellyfin]: <https://jellyfin.org>
[emby]: <https://emby.media>
[plex]: <https://www.plex.tv>
[tautulli]: <https://tautulli.com/>
[rust]: <https://www.rust-lang.org/tools/install>
[toml]: <https://toml.io/en/>
[plex-token]: <https://www.plexopedia.com/plex-media-server/general/plex-token/#plexservertoken>
[custom-format]: <https://trash-guides.info/Sonarr/sonarr-collection-of-custom-formats/#season-pack>
[format-import]: <https://trash-guides.info/Sonarr/sonarr-import-custom-formats/>
[quality-profile]: <https://trash-guides.info/Sonarr/sonarr-setup-quality-profiles/>
