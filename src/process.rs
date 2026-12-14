use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context as _, anyhow};
use tokio::sync::mpsc;
use tracing::{Instrument as _, debug, error, info, info_span, warn};

use crate::{
    Message, boost,
    media_server::{EpisodeRef, NowPlaying, PrefetchKey, Queue, Series, User, WatchKey},
    sonarr,
    util::{once::Seen, time},
};

// Warn once an episode has been searched this many times without landing, so a
// genuinely unobtainable release is visible in the log instead of looping quietly.
const RETRY_WARN_AFTER: u32 = 3;

struct Pending {
    series: Series,
    // BTreeSet so iteration is always (season, episode) ascending — the
    // backend Queue::append impls must receive episodes in playback order.
    owed: BTreeSet<EpisodeRef>,
    last_seen: Instant,
}

/// A configured Sonarr instance and the rules that apply to it.
pub struct Instance {
    pub name: String,
    pub client: sonarr::Client,
    /// Media server libraries served by this instance. Empty means any.
    pub libraries: Vec<String>,
    pub exclude_tag: Option<sonarr::Tag>,
    pub boost: Vec<boost::Rule>,
    /// The tags of `boost`, resolved lazily, to recognise series that a
    /// previous session already boosted.
    pub boost_tags: Vec<sonarr::Tag>,
}

impl Instance {
    pub fn new(
        name: String,
        client: sonarr::Client,
        libraries: Vec<String>,
        exclude_tag: Option<sonarr::Tag>,
        boost: Vec<boost::Rule>,
    ) -> Self {
        let mut labels: Vec<&str> = boost.iter().map(|r| r.tag.as_str()).collect();
        labels.sort_unstable();
        labels.dedup();
        let boost_tags = labels
            .into_iter()
            .map(|l| sonarr::Tag::from(l.to_string()))
            .collect();

        Self {
            name,
            client,
            libraries,
            exclude_tag,
            boost,
            boost_tags,
        }
    }

    fn serves(&self, library: Option<&String>) -> bool {
        self.libraries.is_empty() || library.is_some_and(|l| self.libraries.contains(l))
    }

    /// Whether this series was boosted, by this session or an earlier one.
    async fn is_boosted(&mut self, series: &sonarr::SeriesResource) -> bool {
        for tag in &mut self.boost_tags {
            // Resolved quietly: until the first series is boosted the tag
            // legitimately does not exist yet, and warning about that on every
            // poll would be crying wolf.
            self.client.resolve_tag_quiet(tag).await;
            if series.is_tagged_with(tag) == Some(true) {
                return true;
            }
        }
        false
    }
}

/// Outcome of the fetch pass, kept separate from its error so the upgrade pass
/// can still run and so the play queue learns about missing episodes either way.
struct Fetched {
    /// Episodes of the window that Sonarr has no file for
    missing: Vec<EpisodeRef>,
    /// Episode IDs already handed to an `EpisodeSearch`
    searched_ids: HashSet<i32>,
    /// Seasons the prefetch window reached, which the sweep must leave alone
    window_seasons: HashSet<i32>,
    result: anyhow::Result<()>,
}

impl Default for Fetched {
    fn default() -> Self {
        Self {
            missing: Vec::new(),
            searched_ids: HashSet::new(),
            window_seasons: HashSet::new(),
            result: Ok(()),
        }
    }
}

// Episodes a prefetch searched for that had no file at the time, tracked for as
// long as the series is still being watched. Whether one is due for another
// search is judged from Sonarr's own `lastSearchTime`, not a local timer, so the
// pacing survives a restart.
struct Watch {
    unfulfilled: BTreeMap<EpisodeRef, Attempt>,
    // The `Seen` keys whose prefetch produced these episodes, so they can be
    // un-marked if this entry expires with work still outstanding.
    sources: HashSet<PrefetchKey>,
    last_seen: Instant,
}

struct Attempt {
    count: u32,
}

/// A series a boost rule with `restore_after` switched onto its boosted
/// profile, followed so it can be switched back once nobody watches it.
///
/// Sonarr's quality profile belongs to the whole series, so it cannot be
/// switched back one episode at a time while the boosted viewer is still
/// watching: the episodes ahead need the boosted profile until they land.
/// Restoring therefore waits until the series has gone quiet, then deals with
/// every episode the boosted viewers finished in the meantime.
struct Boosted {
    title: String,
    /// The series as the media server names it, to notice anybody watching it
    /// without asking Sonarr
    media: Series,
    rule: boost::Rule,
    boost_profile_id: i32,
    /// Furthest episode each boosted viewer has started. Everything before
    /// the earliest of these, every one of them has watched.
    positions: HashMap<User, EpisodeRef>,
    /// Last time anybody, boosted or not, was seen watching the series
    last_activity: Instant,
    phase: Phase,
}

enum Phase {
    /// On the boosted profile
    Boosted,
    /// Back on `profile`, waiting for the finished episodes to be replaced
    Restoring {
        profile: sonarr::QualityProfileResource,
        /// Restore searches issued per episode ID
        searches: HashMap<i32, u32>,
        /// Episode IDs already warned about as irreplaceable
        warned: HashSet<i32>,
    },
}

enum RestoreStep {
    /// Check again on the next tick
    Pending,
    /// Nothing left to do, stop following the series
    Done,
}

pub struct Actor {
    rx: mpsc::Receiver<Message>,
    instances: Vec<Instance>,
    seen: Seen<PrefetchKey>,
    prefetch_num: usize,
    request_seasons: bool,
    queue: Option<Arc<dyn Queue + Send + Sync>>,
    pending: HashMap<String, Pending>,
    has_pending: Arc<AtomicBool>,
    pending_ttl: Duration,
    watching: HashMap<WatchKey, Watch>,
    // `None` disables retrying; `Some(d)` is the minimum delay between two
    // searches for the same episode.
    retry: Option<Duration>,
    // `None` disables the off-season sweep; `Some(d)` is the minimum delay
    // before sweeping the same season again.
    sweep: Option<Duration>,
    // Boosted series to switch back once idle, by (instance index, series ID)
    boosted: HashMap<(usize, i32), Boosted>,
}

impl Actor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rx: mpsc::Receiver<Message>,
        instances: Vec<Instance>,
        seen: Seen<PrefetchKey>,
        prefetch_num: usize,
        request_seasons: bool,
        queue: Option<Arc<dyn Queue + Send + Sync>>,
        has_pending: Arc<AtomicBool>,
        pending_ttl: Duration,
        retry: Option<Duration>,
    ) -> Self {
        Self {
            rx,
            instances,
            seen,
            prefetch_num,
            request_seasons,
            queue,
            pending: HashMap::new(),
            has_pending,
            pending_ttl,
            watching: HashMap::new(),
            retry,
            sweep: None,
            boosted: HashMap::new(),
        }
    }

    /// Enable the off-season sweep. Separate from `new` so its already long
    /// argument list does not grow another optional knob.
    #[must_use]
    pub fn with_sweep(mut self, sweep: Option<Duration>) -> Self {
        self.sweep = sweep;
        self
    }
}

impl Actor {
    pub async fn process(&mut self) {
        let mut gc = tokio::time::interval(self.pending_ttl / 4);
        gc.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                msg = self.rx.recv() => {
                    match msg {
                        Some(Message::NowPlaying(np)) => {
                            if let Err(e) = self.prefetch(np).await {
                                error!(err = ?e, "Failed to process");
                            }
                        }
                        None => break,
                    }
                }
                _ = gc.tick() => {
                    self.gc();
                    self.publish_has_pending();
                    self.restore_idle().await;
                }
            }
        }
    }

    pub async fn prefetch(&mut self, np: NowPlaying) -> anyhow::Result<()> {
        self.refresh_pending(&np);
        self.touch_watch(&np);
        self.touch_boosted(&np);

        let result = self.run_prefetch(&np).await;

        if let Ok(Some(pairs)) = &result
            && !pairs.is_empty()
        {
            if self.queue.is_some()
                && let Some(sid) = np.session_id.clone()
            {
                let entry = self.pending.entry(sid).or_insert_with(|| Pending {
                    series: np.series.clone(),
                    owed: BTreeSet::new(),
                    last_seen: Instant::now(),
                });
                entry.owed.extend(pairs.iter().copied());
            }
            self.record_unfulfilled(&np, pairs);
        }

        // The retry pass deliberately runs outside the `Seen` gate, so a repeat
        // poll of the same episode still verifies what the first pass searched.
        let just_searched: &[EpisodeRef] = match &result {
            Ok(Some(pairs)) => pairs,
            _ => &[],
        };
        let just_searched = just_searched.to_vec();
        let retried = self.retry_unfulfilled(&np, &just_searched).await;

        // Always run flush + GC, even if Sonarr work failed — pending state
        // is independent of Sonarr success.
        self.flush_queue(&np).await;
        self.gc();
        self.publish_has_pending();

        result.map(|_| ()).and(retried)
    }

    async fn run_prefetch(&mut self, np: &NowPlaying) -> anyhow::Result<Option<Vec<EpisodeRef>>> {
        if !self.seen.once(PrefetchKey::from(np)) {
            debug!(now_playing = ?np, "skip previously processed item");
            return Ok(None);
        }

        // find the instance holding the series, and the series itself
        let (index, mut series) = self.find_series(np).await?;

        let (client, rule, already_boosted) = {
            let instance = &mut self.instances[index];
            let client = instance.client.clone();

            info!(
                instance = instance.name,
                title = series.title.clone().unwrap_or_else(|| "?".to_string()),
                now_playing = ?np
            );

            // Resolve and match exclusion tag
            if let Some(exclude_tag) = &mut instance.exclude_tag {
                client.update_tag(exclude_tag).await;
                if let Some(true) = series.is_tagged_with(exclude_tag) {
                    info!("excluded via tag");
                    return Ok(None);
                }
            }

            let rule = instance
                .boost
                .iter()
                .find(|rule| rule.matches(&np.user))
                .cloned();

            // Checked even for users without a rule: the series may carry a
            // boosted profile from someone else's session.
            let already_boosted = instance.is_boosted(&series).await;

            (client, rule, already_boosted)
        };

        // Season 0 contains specials without any particular order.
        if np.season == 0 {
            return Ok(None);
        }

        // The quality profile has to be in place before any episode listing is
        // read: `qualityCutoffNotMet` is evaluated against the series' current
        // profile, so reading first would report every existing file as good
        // enough and nothing would ever be upgraded.
        let boost = match &rule {
            Some(rule) => Some(self.apply_boost(&client, &mut series, rule).await?),
            None => None,
        };
        if let (Some(rule), Some(profile)) = (&rule, &boost) {
            self.track_boost(index, &series, np, rule, profile);
        }

        // A boosted series must never be searched season-wise: Sonarr replaces
        // files in place on upgrade, and a season pack covers the episode being
        // streamed right now. This holds for every viewer of the series, not
        // just the one whose rule boosted it.
        let boosted_series = boost.is_some() || already_boosted;
        if boosted_series && self.request_seasons {
            debug!("boosted series, searching episodes instead of seasons");
        }
        let request_seasons = self.request_seasons && !boosted_series;

        let searched = self
            .fetch_missing(&client, &mut series, np, request_seasons)
            .await;

        // The upgrade pass runs even when fetching failed — the two cover
        // different episodes and one shouldn't mask the other.
        let upgrade = match (&rule, &boost) {
            (Some(rule), Some(boost)) => {
                self.upgrade_existing(&client, &series, np, rule, boost, &searched.searched_ids)
                    .await
            }
            _ => Ok(HashSet::new()),
        };

        // Seasons the targeted passes already cover. The sweep skips them so it
        // does not fight a search for episodes about to be watched.
        let mut covered = searched.window_seasons.clone();
        covered.insert(np.season);
        if let Ok(seasons) = &upgrade {
            covered.extend(seasons);
        }
        let swept = self
            .sweep_other_seasons(&client, &mut series, &covered)
            .await;

        searched.result?;
        upgrade?;
        swept?;

        Ok(Some(searched.missing))
    }

    /// Switch the series onto the boosted quality profile and tag it.
    async fn apply_boost(
        &self,
        client: &sonarr::Client,
        series: &mut sonarr::SeriesResource,
        rule: &boost::Rule,
    ) -> anyhow::Result<sonarr::QualityProfileResource> {
        let profile = client
            .resolve_quality_profile(&rule.quality_profile)
            .await
            .with_context(|| format!("resolving quality profile {}", rule.quality_profile))?;

        if profile.upgrade_allowed == Some(false) {
            warn!(
                profile = profile.name,
                "quality profile has upgrades disabled, \
                 Sonarr will not replace any existing file"
            );
        }

        let tag_id = client.resolve_or_create_tag(&rule.tag).await?;

        // Recorded before the switch, while the series still shows where it
        // came from. Only when it is actually leaving that profile, so the tag
        // always names the profile it had before this boost.
        let mut changed = false;
        if rule.restore_after.is_some() && series.quality_profile_id != profile.id {
            changed |= remember_profile(client, series).await?;
        }

        if series.apply_boost(profile.id, tag_id) || changed {
            info!(
                profile = profile.name,
                profile_id = profile.id,
                tag = rule.tag,
                "Boosting series quality"
            );
            client.put_series(series).await?;
        }

        Ok(profile)
    }

    /// Follow a boosted series so it can be restored later. Only for rules with
    /// `restore_after`; without it a boost stays until reverted by hand.
    fn track_boost(
        &mut self,
        index: usize,
        series: &sonarr::SeriesResource,
        np: &NowPlaying,
        rule: &boost::Rule,
        profile: &sonarr::QualityProfileResource,
    ) {
        if rule.restore_after.is_none() {
            return;
        }

        let here = EpisodeRef::new(np.season, np.episode);
        let record = self
            .boosted
            .entry((index, series.id))
            .or_insert_with(|| Boosted {
                title: series.title.clone().unwrap_or_else(|| "?".to_string()),
                media: np.series.clone(),
                rule: rule.clone(),
                boost_profile_id: profile.id,
                positions: HashMap::new(),
                last_activity: Instant::now(),
                phase: Phase::Boosted,
            });

        if matches!(record.phase, Phase::Restoring { .. }) {
            // Downloads already grabbed for the restore may now be refused on
            // import: under the boosted profile they are not an upgrade. The
            // episodes stay finished and are picked up again next time.
            info!("boosted again before the previous restore finished");
        }
        record.phase = Phase::Boosted;
        record.rule = rule.clone();
        record.boost_profile_id = profile.id;
        record.last_activity = Instant::now();

        let position = record.positions.entry(np.user.clone()).or_insert(here);
        *position = (*position).max(here);
    }

    /// Anybody watching a boosted series, boosted or not, postpones restoring
    /// it: a restore replaces files, possibly the one being streamed.
    fn touch_boosted(&mut self, np: &NowPlaying) {
        let now = Instant::now();
        for record in self.boosted.values_mut() {
            if record.media == np.series {
                record.last_activity = now;
            }
        }
    }

    /// Restore the boosted series nobody has watched for their rule's
    /// `restore_after`, and follow up on those already being restored.
    ///
    /// Never sooner than `pending_ttl`, which spans more than one poll: the
    /// absence of a session between two polls says nothing.
    pub async fn restore_idle(&mut self) {
        let now = Instant::now();
        let min_idle = self.pending_ttl;
        let due: Vec<(usize, i32)> = self
            .boosted
            .iter()
            .filter(|(_, r)| {
                r.rule.restore_after.is_some_and(|after| {
                    now.saturating_duration_since(r.last_activity) >= after.max(min_idle)
                })
            })
            .map(|(key, _)| *key)
            .collect();

        for key in due {
            let (index, series_id) = key;
            let Some(mut record) = self.boosted.remove(&key) else {
                continue;
            };
            let instance = &self.instances[index];
            let span = info_span!("restore", instance = instance.name, title = record.title);
            match record
                .restore(&instance.client, series_id)
                .instrument(span)
                .await
            {
                Ok(RestoreStep::Pending) => {
                    self.boosted.insert(key, record);
                }
                Ok(RestoreStep::Done) => {}
                Err(e) => {
                    // Most likely Sonarr being unreachable; try again next tick.
                    error!(title = record.title, "Failed to restore: {e:#}");
                    self.boosted.insert(key, record);
                }
            }
        }
    }

    /// The pre-existing behaviour: make sure the next `prefetch_num` episodes
    /// exist at all, fetching whole seasons when configured to.
    async fn fetch_missing(
        &self,
        client: &sonarr::Client,
        series: &mut sonarr::SeriesResource,
        np: &NowPlaying,
        request_seasons: bool,
    ) -> Fetched {
        let mut fetched = Fetched::default();

        let episodes = match client
            .episode_range(series, np.season, np.episode, self.prefetch_num, false)
            .await
        {
            Ok(episodes) => episodes,
            Err(e) => {
                fetched.result = Err(e);
                return fetched;
            }
        };

        fetched
            .window_seasons
            .extend(episodes.iter().map(|e| e.season_number));

        if episodes.len() < self.prefetch_num {
            info!("Not as many episodes announced, monitor new items instead");
            if let Err(e) = client.monitor_unannounced_episodes(series).await {
                fetched.result = Err(e);
                return fetched;
            }
        } else if !series.monitored {
            series.monitored = true;
            if let Err(e) = client.put_series(series).await {
                fetched.result = Err(e);
                return fetched;
            }
        }

        let missing_episodes: Vec<_> = episodes.into_iter().filter(|e| !e.has_file).collect();
        fetched.missing = missing_episodes
            .iter()
            .map(|e| EpisodeRef::new(e.season_number, e.episode_number))
            .collect();
        let mut episodes_to_search = Vec::new();

        if request_seasons {
            let mut seasons_to_search: HashSet<i32> = HashSet::new();

            for e in missing_episodes {
                if series
                    .season(e.season_number)
                    .is_some_and(sonarr::SeasonResource::is_fully_aired)
                {
                    seasons_to_search.insert(e.season_number);
                } else {
                    episodes_to_search.push(e);
                }
            }

            let mut season_numbers: Vec<_> = seasons_to_search.into_iter().collect();
            season_numbers.sort_unstable();

            let mut error = false;
            for season_num in season_numbers {
                if let Err(err) = client.search_season(series, season_num).await {
                    error!("skip searching for season {season_num}: {err:#}");
                    error = true;
                }
            }
            if error {
                fetched.result = Err(anyhow!("failed searching one or more seasons"));
            }
        } else {
            episodes_to_search = missing_episodes;
        }

        if !episodes_to_search.is_empty() {
            let episodes_to_search: Vec<_> = episodes_to_search
                .into_iter()
                .map(|mut e| {
                    e.monitored = true;
                    e
                })
                .collect();
            fetched
                .searched_ids
                .extend(episodes_to_search.iter().map(|e| e.id));

            if let Err(e) = client.update_episode_monitoring(&episodes_to_search).await {
                fetched.result = Err(e);
            } else if let Err(e) = client.search_episodes(&episodes_to_search).await {
                fetched.result = Err(e);
            }
        }

        fetched
    }

    /// Search for upgrades of the next few episodes, including ones already on
    /// disk. Only ever searches individual episodes.
    async fn upgrade_existing(
        &self,
        client: &sonarr::Client,
        series: &sonarr::SeriesResource,
        np: &NowPlaying,
        rule: &boost::Rule,
        profile: &sonarr::QualityProfileResource,
        already_searched: &HashSet<i32>,
    ) -> anyhow::Result<HashSet<i32>> {
        let episodes = client
            .episode_range(series, np.season, np.episode, rule.prefetch_num, true)
            .await
            .context("fetching episodes to upgrade")?;
        let window_seasons: HashSet<i32> = episodes.iter().map(|e| e.season_number).collect();

        let queued = client
            .queued_episode_ids(series.id)
            .await
            .unwrap_or_else(|e| {
                // Not fatal: the worst case is a duplicate grab, which Sonarr
                // rejects on its own.
                warn!("cannot read the download queue: {e:#}");
                HashSet::new()
            });

        let now = time::now().and_then(|n| i64::try_from(n).ok()).unwrap_or(0);
        let candidates =
            boost::select_upgrades(&episodes, profile, &queued, now, rule.search_cooldown);

        let to_search: Vec<_> = candidates
            .into_iter()
            .filter(|e| !already_searched.contains(&e.id))
            .map(|mut e| {
                // A search only grabs for a monitored episode, and in a
                // prefetcharr library plenty of upcoming episodes are not.
                e.monitored = true;
                e
            })
            .collect();

        if to_search.is_empty() {
            info!("Nothing to upgrade");
            return Ok(window_seasons);
        }

        client.update_episode_monitoring(&to_search).await?;
        client.search_episodes(&to_search).await?;

        Ok(window_seasons)
    }

    fn refresh_pending(&mut self, np: &NowPlaying) {
        let Some(sid) = np.session_id.as_deref() else {
            return;
        };
        if let Some(p) = self.pending.get_mut(sid) {
            // If the user switched to a different series within the same
            // session, drop stale owed pairs — they belong to the previous
            // show and would never be resolvable in the new context.
            if p.series != np.series {
                p.series = np.series.clone();
                p.owed.clear();
            }
            p.last_seen = Instant::now();
        }
    }

    async fn flush_queue(&mut self, np: &NowPlaying) {
        let Some(queue) = self.queue.clone() else {
            return;
        };
        let Some(sid) = np.session_id.as_deref() else {
            return;
        };
        let Some(pending) = self.pending.get(sid) else {
            return;
        };
        if pending.owed.is_empty() {
            return;
        }
        let owed: Vec<EpisodeRef> = pending.owed.iter().copied().collect();
        match queue.append(np, &owed).await {
            Ok(success) => {
                if let Some(entry) = self.pending.get_mut(sid) {
                    entry.owed.retain(|p| !success.contains(p));
                    if entry.owed.is_empty() {
                        self.pending.remove(sid);
                    }
                }
            }
            Err(e) => {
                warn!(err = ?e, session_id = sid, "queue append failed");
            }
        }
    }

    /// Search whole seasons other than the one being watched, to backfill the
    /// rest of the series in fewer indexer queries than one search per episode.
    ///
    /// The season being streamed is never swept. Sonarr replaces files in place
    /// on upgrade and a season pack covers the episode playing right now, so a
    /// pack for the current season could swap the file out mid-playback. Other
    /// seasons carry no such risk.
    async fn sweep_other_seasons(
        &mut self,
        client: &sonarr::Client,
        series: &mut sonarr::SeriesResource,
        covered: &HashSet<i32>,
    ) -> anyhow::Result<()> {
        let Some(cooldown) = self.sweep else {
            return Ok(());
        };
        let cooldown = i64::try_from(cooldown.as_secs()).unwrap_or(i64::MAX);
        let now = time::now().and_then(|n| i64::try_from(n).ok()).unwrap_or(0);

        let episodes = client
            .episodes(series, false)
            .await
            .context("listing episodes to sweep")?;

        let mut by_season: BTreeMap<i32, Vec<&sonarr::EpisodeResource>> = BTreeMap::new();
        for e in &episodes {
            by_season.entry(e.season_number).or_default().push(e);
        }

        let candidates: Vec<i32> = by_season
            .into_iter()
            .filter(|(num, _)| {
                // Specials have no meaningful order, so they are never part of
                // a prefetch and never worth a bulk search.
                *num != 0
            })
            .filter(|(num, _)| !covered.contains(num))
            .filter(|(num, _)| {
                series
                    .season(*num)
                    .is_some_and(sonarr::SeasonResource::is_fully_aired)
            })
            .filter(|(_, eps)| eps.iter().any(|e| !e.has_file))
            .filter(|(num, eps)| {
                // Judged from the most recent search across the season: if any
                // episode was searched lately the season as a whole was too.
                let last = eps
                    .iter()
                    .filter_map(|e| e.last_search_time.as_deref())
                    .filter_map(time::parse_utc_timestamp)
                    .max();
                let recent = last.is_some_and(|last| now.saturating_sub(last) < cooldown);
                if recent {
                    debug!(season = num, "swept recently, skipping");
                }
                !recent
            })
            .map(|(num, _)| num)
            .collect();

        for num in candidates {
            info!(season = num, "sweeping season");
            if let Err(err) = client.search_season(series, num).await {
                // One unsweepable season must not abort the rest.
                error!("skip sweeping season {num}: {err:#}");
            }
        }

        Ok(())
    }

    fn touch_watch(&mut self, np: &NowPlaying) {
        if let Some(watch) = self.watching.get_mut(&WatchKey::from(np)) {
            watch.last_seen = Instant::now();
        }
    }

    fn record_unfulfilled(&mut self, np: &NowPlaying, refs: &[EpisodeRef]) {
        if self.retry.is_none() {
            return;
        }
        let now = Instant::now();
        let watch = self
            .watching
            .entry(WatchKey::from(np))
            .or_insert_with(|| Watch {
                unfulfilled: BTreeMap::new(),
                sources: HashSet::new(),
                last_seen: now,
            });
        watch.last_seen = now;
        watch.sources.insert(PrefetchKey::from(np));
        for r in refs {
            watch.unfulfilled.entry(*r).or_insert(Attempt { count: 1 });
        }
    }

    // Re-check the episodes an earlier prefetch searched for and search again for
    // the ones that still have no file. Runs on every poll, independently of the
    // `Seen` gate that stops `run_prefetch` from repeating.
    /// Re-check the episodes an earlier prefetch searched for and search again
    /// for those that still have no file. Runs on every poll, independently of
    /// the `Seen` gate that stops `run_prefetch` from repeating.
    ///
    /// Only ever searches individual episodes, never seasons: a season pack
    /// would cover the episode being streamed right now.
    ///
    /// `just_searched` are the episodes the fetch pass handled moments ago in
    /// this same poll. They must be excluded: Sonarr queues a search command
    /// asynchronously, so `lastSearchTime` is still unset when we re-read the
    /// episode, and the cooldown alone would let an immediate duplicate through.
    async fn retry_unfulfilled(
        &mut self,
        np: &NowPlaying,
        just_searched: &[EpisodeRef],
    ) -> anyhow::Result<()> {
        let Some(retry_interval) = self.retry else {
            return Ok(());
        };
        let key = WatchKey::from(np);
        let tracked: HashSet<EpisodeRef> = match self.watching.get(&key) {
            Some(w) if !w.unfulfilled.is_empty() => w.unfulfilled.keys().copied().collect(),
            _ => return Ok(()),
        };

        let (index, series) = self.find_series(np).await?;
        let client = self.instances[index].client.clone();
        let episodes = client.episodes_matching(&series, &tracked).await?;

        let known: HashSet<EpisodeRef> = episodes
            .iter()
            .map(|e| EpisodeRef::new(e.season_number, e.episode_number))
            .collect();
        let landed: HashSet<EpisodeRef> = episodes
            .iter()
            .filter(|e| e.has_file)
            .map(|e| EpisodeRef::new(e.season_number, e.episode_number))
            .collect();

        let Some(watch) = self.watching.get_mut(&key) else {
            return Ok(());
        };
        for r in &landed {
            info!(episode = %r, "prefetched episode is now available");
        }
        // Drop what landed, plus anything Sonarr no longer lists — an episode it
        // does not know about can never land.
        watch
            .unfulfilled
            .retain(|r, _| known.contains(r) && !landed.contains(r));

        if watch.unfulfilled.is_empty() {
            self.watching.remove(&key);
            return Ok(());
        }

        // Pacing comes from Sonarr's own `lastSearchTime` rather than a local
        // timer, so it survives a restart and accounts for searches this process
        // never issued.
        let now = time::now().and_then(|n| i64::try_from(n).ok()).unwrap_or(0);
        let cooldown = i64::try_from(retry_interval.as_secs()).unwrap_or(i64::MAX);
        let still_missing: HashSet<EpisodeRef> = watch.unfulfilled.keys().copied().collect();

        // An episode already in Sonarr's download queue is on its way; searching
        // again would only fight the download in progress.
        let queued = client
            .queued_episode_ids(series.id)
            .await
            .unwrap_or_else(|e| {
                warn!("cannot read the download queue, retrying anyway: {e:#}");
                HashSet::new()
            });

        let candidates = select_retries(
            episodes,
            &still_missing,
            just_searched,
            &queued,
            now,
            cooldown,
        );
        if candidates.is_empty() {
            return Ok(());
        }

        let refs: Vec<EpisodeRef> = candidates
            .iter()
            .map(|e| EpisodeRef::new(e.season_number, e.episode_number))
            .collect();
        info!(
            episodes = ?refs.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "prefetched episodes still missing, searching again"
        );
        client.update_episode_monitoring(&candidates).await?;
        client.search_episodes(&candidates).await?;

        if let Some(watch) = self.watching.get_mut(&key) {
            for r in &refs {
                if let Some(attempt) = watch.unfulfilled.get_mut(r) {
                    attempt.count += 1;
                    if attempt.count >= RETRY_WARN_AFTER {
                        warn!(
                            episode = %r,
                            attempts = attempt.count,
                            "episode still unavailable after repeated searches"
                        );
                    }
                }
            }
        }

        Ok(())
    }

    fn gc(&mut self) {
        let now = Instant::now();
        let ttl = self.pending_ttl;
        self.pending
            .retain(|_, p| now.saturating_duration_since(p.last_seen) <= ttl);

        // A watch expiring with episodes still missing means the prefetch never
        // completed. Un-mark its `Seen` keys so replaying that episode another day
        // runs a fresh prefetch instead of being skipped as already handled.
        let seen = &mut self.seen;
        self.watching.retain(|_, w| {
            if now.saturating_duration_since(w.last_seen) <= ttl {
                return true;
            }
            if !w.unfulfilled.is_empty() {
                for key in &w.sources {
                    debug!(?key, "re-arming prefetch abandoned with episodes missing");
                    seen.forget(key);
                }
            }
            false
        });
    }

    fn publish_has_pending(&self) {
        self.has_pending
            .store(!self.pending.is_empty(), Ordering::Relaxed);
    }

    /// Locate the series among the configured Sonarr instances.
    ///
    /// Only instances serving the session's library are considered; among
    /// those, the first one that knows the series wins. A series present on
    /// several instances is reported so the ambiguity can be resolved with
    /// per-instance `libraries`.
    async fn find_series(
        &mut self,
        np: &NowPlaying,
    ) -> Result<(usize, sonarr::SeriesResource), anyhow::Error> {
        let mut found: Option<(usize, sonarr::SeriesResource)> = None;

        for (index, instance) in self.instances.iter().enumerate() {
            if !instance.serves(np.library.as_ref()) {
                debug!(
                    instance = instance.name,
                    library = ?np.library,
                    "instance does not serve this library"
                );
                continue;
            }

            let series = match instance.client.series().await {
                Ok(series) => series,
                Err(e) => {
                    // One unreachable instance must not hide a series held by
                    // another.
                    error!(instance = instance.name, "cannot list series: {e:#}");
                    continue;
                }
            };

            let Some(series) = series.into_iter().find(|s| match &np.series {
                Series::Title(t) => s.title.as_ref() == Some(t),
                Series::Tvdb(i) => &s.tvdb_id == i,
            }) else {
                continue;
            };

            match &found {
                None => found = Some((index, series)),
                Some((first, _)) => warn!(
                    instance = instance.name,
                    chosen = self.instances[*first].name,
                    "series exists on more than one instance, using the first match"
                ),
            }
        }

        found.ok_or_else(|| {
            // Say which instances were actually consulted. The usual cause is
            // a library that routes to no instance, or a series held by an
            // instance the configuration never mentions.
            let considered: Vec<&str> = self
                .instances
                .iter()
                .filter(|i| i.serves(np.library.as_ref()))
                .map(|i| i.name.as_str())
                .collect();
            let configured: Vec<&str> = self.instances.iter().map(|i| i.name.as_str()).collect();
            anyhow!(
                "series {:?} (library {:?}, user {:?}) not found in Sonarr; \
                 searched instances {considered:?} out of {configured:?}",
                np.series,
                np.library,
                np.user.name,
            )
        })
    }
}

/// Tag the series with the quality profile it is on now, replacing any older
/// record. Returns whether the series' tags changed.
async fn remember_profile(
    client: &sonarr::Client,
    series: &mut sonarr::SeriesResource,
) -> anyhow::Result<bool> {
    let previous = client
        .quality_profiles()
        .await
        .context("retrieving quality profiles")?
        .into_iter()
        .find(|p| p.id == series.quality_profile_id);
    let Some(previous) = previous else {
        warn!(
            profile_id = series.quality_profile_id,
            "cannot tell which quality profile the series is on, \
             it will need `restore_profile` to be restored"
        );
        return Ok(false);
    };

    let label = boost::restore_tag_label(&previous);
    let labels = client.tag_labels().await?;
    let tag_id = match labels.iter().find(|(_, l)| **l == label) {
        Some((id, _)) => *id,
        None => client
            .create_tag(&label)
            .await
            .with_context(|| format!("creating tag {label}"))?,
    };
    let stale: Vec<i32> = series
        .tags
        .iter()
        .flatten()
        .copied()
        .filter(|id| *id != tag_id)
        .filter(|id| {
            labels
                .get(id)
                .is_some_and(|l| boost::parse_restore_tag(l).is_some())
        })
        .collect();

    debug!(
        profile = previous.name,
        tag = label,
        "remembering the previous quality profile"
    );
    Ok(series.replace_tag(tag_id, &stale))
}

impl Boosted {
    /// One step of switching the series back: the profile switch on the first
    /// call, then searches for the finished episodes until none holds a boosted
    /// file any more, then removing the tags.
    async fn restore(
        &mut self,
        client: &sonarr::Client,
        series_id: i32,
    ) -> anyhow::Result<RestoreStep> {
        let Some(mut series) = client.series_by_id(series_id).await? else {
            info!("series is no longer in Sonarr, nothing to restore");
            return Ok(RestoreStep::Done);
        };
        let labels = client.tag_labels().await?;

        let profile = match &self.phase {
            Phase::Restoring { profile, .. } => {
                // A dry run never applied the switch, so the profile is still
                // the boosted one; that is not a change by hand.
                if series.quality_profile_id != profile.id && !client.is_dry_run() {
                    info!("quality profile was changed by hand, leaving the series alone");
                    return Ok(RestoreStep::Done);
                }
                profile.clone()
            }
            Phase::Boosted => {
                let Some(profile) = self.switch_back(client, &mut series, &labels).await? else {
                    return Ok(RestoreStep::Done);
                };
                self.phase = Phase::Restoring {
                    profile: profile.clone(),
                    searches: HashMap::new(),
                    warned: HashSet::new(),
                };
                profile
            }
        };

        let Some(watched_up_to) = self.positions.values().min().copied() else {
            return Ok(RestoreStep::Done);
        };

        // Read after the switch: `qualityCutoffNotMet` is evaluated against the
        // series' current profile, and that is what says whether a search can
        // replace a file.
        let episodes = client
            .episodes(&series, true)
            .await
            .context("fetching episodes to restore")?;
        let boosted = boost::select_restores(&episodes, &profile, watched_up_to);

        if boosted.is_empty() {
            let ids: Vec<i32> = labels
                .iter()
                .filter(|(_, l)| **l == self.rule.tag || boost::parse_restore_tag(l).is_some())
                .map(|(id, _)| *id)
                .collect();
            info!(
                profile = profile.name,
                "Restored: every finished episode is back at the previous quality, \
                 removing the boost tag"
            );
            if series.remove_tags(&ids) {
                client.put_series(&series).await?;
            }
            return Ok(RestoreStep::Done);
        }

        self.search_finished(client, series.id, &profile, boosted)
            .await?;

        if client.is_dry_run() {
            info!("dry run: not following the restore any further");
            return Ok(RestoreStep::Done);
        }

        Ok(RestoreStep::Pending)
    }

    /// Search the finished episodes that still hold a boosted file, as far as
    /// Sonarr can replace them and they are not already on their way.
    async fn search_finished(
        &mut self,
        client: &sonarr::Client,
        series_id: i32,
        profile: &sonarr::QualityProfileResource,
        boosted: Vec<sonarr::EpisodeResource>,
    ) -> anyhow::Result<()> {
        let queued = client
            .queued_episode_ids(series_id)
            .await
            .unwrap_or_else(|e| {
                warn!("cannot read the download queue: {e:#}");
                HashSet::new()
            });
        let now = time::now().and_then(|n| i64::try_from(n).ok()).unwrap_or(0);
        let cooldown = i64::try_from(self.rule.search_cooldown.as_secs()).unwrap_or(i64::MAX);

        let Phase::Restoring {
            searches, warned, ..
        } = &mut self.phase
        else {
            unreachable!("switched to restoring above");
        };

        let mut to_search = Vec::new();
        for mut e in boosted {
            let episode = EpisodeRef::new(e.season_number, e.episode_number);

            // Sonarr never replaces a file with one it ranks lower. Unless the
            // profile ranks the boosted quality below its cutoff, a search
            // finds nothing to grab. A dry run never switched the profile, so
            // what Sonarr reports here would be about the boosted one.
            if !client.is_dry_run() && !boost::needs_upgrade(&e, profile) {
                if warned.insert(e.id) {
                    let quality = e
                        .episode_file
                        .as_ref()
                        .and_then(|f| f.quality())
                        .map_or("?", |q| q.name.as_str());
                    let cutoff = profile.cutoff_name().unwrap_or("its cutoff");
                    warn!(
                        %episode,
                        "{episode} is {quality}, which {profile} does not allow, but \
                         Sonarr ranks it above {cutoff} and never replaces a file with \
                         a lower ranked one. In Sonarr, drag {quality} below {cutoff} in \
                         {profile}'s quality list so it can be replaced",
                        profile = profile.name,
                    );
                }
                continue;
            }

            if queued.contains(&e.id) {
                debug!(%episode, "already downloading");
                continue;
            }

            // The first search for a restore goes out at once, whatever the
            // boost searched recently. Repeats wait out the cooldown: a release
            // missing an hour ago rarely turns up since.
            let searched_before = searches.get(&e.id).is_some_and(|n| *n > 0);
            let recent = e
                .last_search_time
                .as_deref()
                .and_then(time::parse_utc_timestamp)
                .is_some_and(|last| now.saturating_sub(last) < cooldown);
            if searched_before && recent {
                debug!(%episode, "searched recently, skipping");
                continue;
            }

            e.monitored = true;
            to_search.push(e);
        }

        if !to_search.is_empty() {
            info!(
                profile = profile.name,
                "Searching finished episodes at the restored quality"
            );
            client.update_episode_monitoring(&to_search).await?;
            client.search_episodes(&to_search).await?;

            for e in &to_search {
                let count = searches.entry(e.id).or_insert(0);
                *count += 1;
                if *count >= RETRY_WARN_AFTER {
                    warn!(
                        episode = %EpisodeRef::new(e.season_number, e.episode_number),
                        attempts = *count,
                        "still no release at the restored quality after repeated searches"
                    );
                }
            }
        }

        Ok(())
    }

    /// Switch the series back to the profile it had before the boost. `None`
    /// when that is unknown or the series should be left alone.
    async fn switch_back(
        &self,
        client: &sonarr::Client,
        series: &mut sonarr::SeriesResource,
        labels: &HashMap<i32, String>,
    ) -> anyhow::Result<Option<sonarr::QualityProfileResource>> {
        let profiles = client
            .quality_profiles()
            .await
            .context("retrieving quality profiles")?;

        let remembered = series
            .tags
            .iter()
            .flatten()
            .filter_map(|id| labels.get(id))
            .find_map(|l| boost::parse_restore_tag(l))
            .and_then(|id| {
                let found = profiles.iter().find(|p| p.id == id);
                if found.is_none() {
                    warn!(
                        profile_id = id,
                        "the recorded previous quality profile no longer exists"
                    );
                }
                found
            });
        let fallback = || {
            let name = self.rule.restore_profile.as_ref()?;
            let found = profiles.iter().find(|p| p.name.eq_ignore_ascii_case(name));
            if found.is_none() {
                warn!(
                    profile = name,
                    "no quality profile named after `restore_profile`"
                );
            }
            found
        };
        let Some(target) = remembered.or_else(fallback).cloned() else {
            warn!(
                "not restoring: the quality profile the series had before the boost is \
                 unknown. It was boosted before restoring was enabled; set \
                 `restore_profile` or switch it back by hand"
            );
            return Ok(None);
        };

        if target.id == self.boost_profile_id {
            warn!(
                profile = target.name,
                "not restoring: the profile to restore is the boosted one"
            );
            return Ok(None);
        }
        if series.quality_profile_id == target.id {
            // Already switched back, by hand or before a restart.
            return Ok(Some(target));
        }
        if series.quality_profile_id != self.boost_profile_id {
            info!("quality profile was changed by hand since the boost, leaving the series alone");
            return Ok(None);
        }

        if target.upgrade_allowed == Some(false) {
            warn!(
                profile = target.name,
                "the restored profile has upgrades disabled, \
                 Sonarr will not replace any boosted file under it"
            );
        }
        info!(
            profile = target.name,
            profile_id = target.id,
            "Nobody is watching any more, restoring the previous quality profile"
        );
        series.quality_profile_id = target.id;
        client.put_series(series).await?;

        Ok(Some(target))
    }
}

/// Pick the episodes of a tracked window that are worth searching for again.
///
/// Kept out of `retry_unfulfilled` so the filtering rules read as a list rather
/// than as one long method, mirroring `boost::select_upgrades`.
fn select_retries(
    episodes: Vec<sonarr::EpisodeResource>,
    still_missing: &HashSet<EpisodeRef>,
    just_searched: &[EpisodeRef],
    queued: &HashSet<i32>,
    now: i64,
    cooldown: i64,
) -> Vec<sonarr::EpisodeResource> {
    episodes
        .into_iter()
        .filter(|e| still_missing.contains(&EpisodeRef::new(e.season_number, e.episode_number)))
        .filter(|e| !just_searched.contains(&EpisodeRef::new(e.season_number, e.episode_number)))
        .filter(|e| {
            let downloading = queued.contains(&e.id);
            if downloading {
                debug!(id = e.id, "episode is downloading, not searching again");
            }
            !downloading
        })
        .filter(|e| {
            let recent = e
                .last_search_time
                .as_deref()
                .and_then(time::parse_utc_timestamp)
                .is_some_and(|last| now.saturating_sub(last) < cooldown);
            if recent {
                debug!(id = e.id, "searched recently, skipping");
            }
            !recent
        })
        .map(|mut e| {
            // A search only grabs for a monitored episode, and plenty of
            // upcoming episodes are not.
            e.monitored = true;
            e
        })
        .collect()
}

#[cfg(test)]
mod test {
    use std::{
        collections::HashSet,
        sync::{Arc, Mutex, atomic::AtomicBool, atomic::Ordering},
        time::Duration,
    };

    use futures::{FutureExt, future::BoxFuture};
    use serde_json::json;
    use tokio::sync::mpsc;

    use crate::{
        boost,
        fake_sonarr::{
            FakeSonarr, make_episode, make_episode_with_file, make_episode_with_quality,
            make_quality_profile, make_quality_profile_with_items, make_season, make_series,
        },
        media_server::{EpisodeRef, NowPlaying, Queue, Series, User, test::np_default},
        util::once,
    };

    type AppendCall = (String, Vec<EpisodeRef>);

    #[derive(Default)]
    struct FakeQueue {
        calls: Mutex<Vec<AppendCall>>,
        next_success: Mutex<Option<HashSet<EpisodeRef>>>,
    }

    impl FakeQueue {
        fn calls(&self) -> Vec<AppendCall> {
            self.calls.lock().unwrap().clone()
        }

        fn override_next(&self, success: HashSet<EpisodeRef>) {
            *self.next_success.lock().unwrap() = Some(success);
        }
    }

    impl Queue for FakeQueue {
        fn append(
            &self,
            np: &NowPlaying,
            episodes: &[EpisodeRef],
        ) -> BoxFuture<'_, anyhow::Result<HashSet<EpisodeRef>>> {
            let sid = np.session_id.clone().unwrap_or_default();
            let pairs: Vec<EpisodeRef> = episodes.to_vec();
            self.calls.lock().unwrap().push((sid, pairs.clone()));
            let success = self
                .next_success
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| pairs.into_iter().collect());
            async move { Ok(success) }.boxed()
        }
    }

    /// A single Sonarr instance serving every library, with no rules attached.
    fn instance(fake: &FakeSonarr) -> super::Instance {
        instance_with(fake, Vec::new(), None, Vec::new())
    }

    fn instance_with(
        fake: &FakeSonarr,
        libraries: Vec<&str>,
        exclude_tag: Option<String>,
        boost: Vec<boost::Rule>,
    ) -> super::Instance {
        super::Instance::new(
            "test".to_string(),
            crate::sonarr::Client::new(fake.url(), "secret", false).unwrap(),
            libraries.into_iter().map(ToString::to_string).collect(),
            exclude_tag.map(crate::sonarr::Tag::from),
            boost,
        )
    }

    fn boost_rule(users: &[&str], quality_profile: &str, prefetch_num: usize) -> boost::Rule {
        boost::Rule::from(crate::config::Boost {
            users: users.iter().map(ToString::to_string).collect(),
            quality_profile: quality_profile.to_string(),
            prefetch_num,
            tag: "hq-boosted".to_string(),
            search_cooldown: 0,
            restore_after: None,
            restore_profile: None,
        })
    }

    fn actor_with_instances(
        instances: Vec<super::Instance>,
        prefetch_num: usize,
        request_seasons: bool,
    ) -> super::Actor {
        let (_tx, rx) = mpsc::channel(1);
        super::Actor::new(
            rx,
            instances,
            once::Seen::default(),
            prefetch_num,
            request_seasons,
            None,
            Arc::new(AtomicBool::new(false)),
            Duration::from_secs(3600),
            None,
        )
    }

    fn actor_with_queue(
        fake: &FakeSonarr,
        prefetch_num: usize,
        queue: Arc<FakeQueue>,
        has_pending: Arc<AtomicBool>,
        pending_ttl: Duration,
    ) -> super::Actor {
        let (_tx, rx) = mpsc::channel(1);
        super::Actor::new(
            rx,
            vec![instance(fake)],
            once::Seen::default(),
            prefetch_num,
            false,
            Some(queue as Arc<dyn Queue + Send + Sync>),
            has_pending,
            pending_ttl,
            None,
        )
    }

    fn default_series() -> serde_json::Value {
        make_series(
            1234,
            "TestShow",
            5678,
            &[
                make_season(0, false, true),
                make_season(1, false, true),
                make_season(2, false, true),
            ],
        )
    }

    fn default_episodes() -> Vec<serde_json::Value> {
        let mut eps = Vec::new();
        for s in 1..=2 {
            for e in 1..=8 {
                eps.push(make_episode(s * 10 + e, 1234, s, e, false));
            }
        }
        eps
    }

    fn actor(fake: &FakeSonarr, prefetch_num: usize, request_seasons: bool) -> super::Actor {
        actor_with_instances(vec![instance(fake)], prefetch_num, request_seasons)
    }

    fn actor_with_tag(
        fake: &FakeSonarr,
        prefetch_num: usize,
        request_seasons: bool,
        exclude_tag: Option<String>,
    ) -> super::Actor {
        let instance = instance_with(fake, Vec::new(), exclude_tag, Vec::new());
        actor_with_instances(vec![instance], prefetch_num, request_seasons)
    }

    /// An actor whose only instance boosts `users` onto `quality_profile`.
    fn actor_with_boost(
        fake: &FakeSonarr,
        prefetch_num: usize,
        request_seasons: bool,
        rule: boost::Rule,
    ) -> super::Actor {
        let instance = instance_with(fake, Vec::new(), None, vec![rule]);
        actor_with_instances(vec![instance], prefetch_num, request_seasons)
    }

    /// An actor with retrying enabled. `retry_interval` is kept tiny so tests
    /// can step past it with a real sleep instead of mocking the clock.
    fn actor_with_retry(
        fake: &FakeSonarr,
        prefetch_num: usize,
        retry_interval: Duration,
        ttl: Duration,
    ) -> super::Actor {
        let mut actor = actor_with_instances(vec![instance(fake)], prefetch_num, false);
        actor.retry = Some(retry_interval);
        actor.pending_ttl = ttl;
        actor
    }

    // Prefetching from mid-season triggers season searches for the current and next season
    #[tokio::test]
    #[test_log::test]
    async fn search_next() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        actor(&fake, 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(fake.series_state(1234)["monitored"].as_bool().unwrap());
        assert!(
            fake.series_state(1234)["seasons"][1]["monitored"]
                .as_bool()
                .unwrap()
        );
        assert!(
            fake.series_state(1234)["seasons"][2]["monitored"]
                .as_bool()
                .unwrap()
        );
        assert_eq!(
            fake.commands(),
            vec![
                json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 1}),
                json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 2}),
            ]
        );
        Ok(())
    }

    // With request_seasons disabled, prefetches individual episodes across season boundaries
    #[tokio::test]
    #[test_log::test]
    async fn search_episodes() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        actor(&fake, 3, false)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(fake.series_state(1234)["monitored"].as_bool().unwrap());
        assert!(fake.episode(18)["monitored"].as_bool().unwrap());
        assert!(fake.episode(21)["monitored"].as_bool().unwrap());
        assert!(fake.episode(22)["monitored"].as_bool().unwrap());
        assert!(!fake.episode(11)["monitored"].as_bool().unwrap());
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [18, 21, 22]}),]
        );
        Ok(())
    }

    // When fewer episodes remain than prefetch_num, monitors unannounced episodes and searches only what's available
    #[tokio::test]
    #[test_log::test]
    async fn search_episodes_exceeding() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        actor(&fake, 3, false)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 2,
                ..np_default()
            })
            .await?;

        // monitor_unannounced_episodes: series monitored, last season monitored
        assert!(fake.series_state(1234)["monitored"].as_bool().unwrap());
        assert!(
            fake.series_state(1234)["seasons"][2]["monitored"]
                .as_bool()
                .unwrap()
        );
        // Episode monitoring restored: all s2 episodes back to unmonitored except the searched one
        assert!(!fake.episode(21)["monitored"].as_bool().unwrap());
        assert!(fake.episode(28)["monitored"].as_bool().unwrap());
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [28]}),]
        );
        Ok(())
    }

    // Watching the pilot triggers unannounced episode monitoring since remaining episodes < prefetch_num
    #[tokio::test]
    #[test_log::test]
    async fn pilot() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        actor(&fake, 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 1,
                season: 1,
                ..np_default()
            })
            .await?;

        // monitor_unannounced_episodes called (only 1 ep remaining in s1 < prefetch_num=2)
        assert!(fake.series_state(1234)["monitored"].as_bool().unwrap());
        assert!(
            fake.series_state(1234)["seasons"][1]["monitored"]
                .as_bool()
                .unwrap()
        );
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 1}),]
        );
        Ok(())
    }

    // Season 0 (specials) is skipped without triggering any searches or monitoring changes
    #[tokio::test]
    #[test_log::test]
    async fn special_episode() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());

        actor(&fake, 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 1,
                season: 0,
                ..np_default()
            })
            .await?;

        assert!(!fake.series_state(1234)["monitored"].as_bool().unwrap());
        assert!(fake.commands().is_empty());
        Ok(())
    }

    // When a season is already monitored, its episodes are explicitly monitored before searching
    #[tokio::test]
    #[test_log::test]
    async fn monitor_episodes_of_monitored_season() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        let mut series = default_series();
        series["seasons"][1]["monitored"] = true.into();
        fake.add_series(series);
        fake.add_episodes(default_episodes());

        actor(&fake, 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 1,
                season: 1,
                ..np_default()
            })
            .await?;

        // Season 1 was already monitored → episodes must be explicitly monitored
        for e in 11..=18 {
            assert!(
                fake.episode(e)["monitored"].as_bool().unwrap(),
                "s1e{} should be monitored",
                e - 10
            );
        }
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 1}),]
        );
        Ok(())
    }

    // Seasons still airing fall back to episode search instead of season search
    #[tokio::test]
    #[test_log::test]
    async fn search_season_not_fully_aired() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        let mut series = default_series();
        series["monitored"] = true.into();
        series["seasons"][1] = make_season(1, false, false);
        fake.add_series(series);
        fake.add_episodes(default_episodes());

        actor(&fake, 1, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(fake.episode(18)["monitored"].as_bool().unwrap());
        assert!(!fake.episode(17)["monitored"].as_bool().unwrap());
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [18]}),]
        );
        Ok(())
    }

    // Fully aired seasons use season search while still-airing seasons fall back to episode search
    #[tokio::test]
    #[test_log::test]
    async fn search_season_mixed() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        let mut series = default_series();
        series["monitored"] = true.into();
        series["seasons"][1] = make_season(1, false, false);
        fake.add_series(series);
        fake.add_episodes(default_episodes());

        actor(&fake, 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        // Season 2 fully aired → SeasonSearch
        assert!(
            fake.series_state(1234)["seasons"][2]["monitored"]
                .as_bool()
                .unwrap()
        );
        // Season 1 still airing → EpisodeSearch for s1e8
        assert!(fake.episode(18)["monitored"].as_bool().unwrap());
        assert_eq!(
            fake.commands(),
            vec![
                json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 2}),
                json!({"name": "EpisodeSearch", "episodeIds": [18]}),
            ]
        );
        Ok(())
    }

    // Series with a matching exclusion tag is skipped without any searches
    #[tokio::test]
    #[test_log::test]
    async fn exclude_tag_skips_series() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_tag(1, "no-prefetch");
        let mut series = default_series();
        series["tags"] = json!([1]);
        fake.add_series(series);
        fake.add_episodes(default_episodes());

        actor_with_tag(&fake, 2, true, Some("no-prefetch".to_string()))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(!fake.series_state(1234)["monitored"].as_bool().unwrap());
        assert!(fake.commands().is_empty());
        Ok(())
    }

    // Series without the exclusion tag is processed normally
    #[tokio::test]
    #[test_log::test]
    async fn exclude_tag_allows_untagged_series() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_tag(1, "no-prefetch");
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        actor_with_tag(&fake, 1, true, Some("no-prefetch".to_string()))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(!fake.commands().is_empty());
        Ok(())
    }

    // Unresolved exclusion tag label does not exclude any series
    #[tokio::test]
    #[test_log::test]
    async fn exclude_tag_unresolved() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        let mut series = default_series();
        series["tags"] = json!([1]);
        fake.add_series(series);
        fake.add_episodes(default_episodes());

        actor_with_tag(&fake, 1, true, Some("no-prefetch".to_string()))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(!fake.commands().is_empty());
        Ok(())
    }

    // Duplicate NowPlaying for s01e07 is skipped on second prefetch call
    #[tokio::test]
    #[test_log::test]
    async fn deduplicate() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let np = NowPlaying {
            series: Series::Title("TestShow".to_string()),
            episode: 7,
            season: 1,
            ..np_default()
        };

        let mut actor = actor(&fake, 1, true);
        actor.prefetch(np.clone()).await?;
        actor.prefetch(np).await?;

        assert_eq!(
            fake.commands(),
            vec![json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 1})],
        );
        Ok(())
    }

    // Series can be found by TVDB ID instead of title
    #[tokio::test]
    #[test_log::test]
    async fn find_series_by_tvdb_id() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        actor(&fake, 1, true)
            .prefetch(NowPlaying {
                series: Series::Tvdb(5678),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(!fake.commands().is_empty());
        Ok(())
    }

    // Prefetching a series not in Sonarr returns an error
    #[tokio::test]
    #[test_log::test]
    async fn series_not_found() {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());

        let result = actor(&fake, 1, true)
            .prefetch(NowPlaying {
                series: Series::Title("Unknown".to_string()),
                episode: 1,
                season: 1,
                ..np_default()
            })
            .await;

        assert!(result.is_err());
    }

    // s01e08 already has a file so only s02e01 is searched
    #[tokio::test]
    #[test_log::test]
    async fn skip_downloaded_episodes() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        let mut eps = default_episodes();
        // Mark s01e08 as already downloaded
        eps[7]["hasFile"] = true.into();
        fake.add_episodes(eps);

        actor(&fake, 2, false)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        // s01e08 has_file=true so only s02e01 is searched
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [21]})]
        );
        Ok(())
    }

    // Queue::append is invoked with the prefetch range when a session_id is
    // present and the actor has a queue handle
    #[tokio::test]
    #[test_log::test]
    async fn queue_append_called() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let queue = Arc::new(FakeQueue::default());
        let has_pending = Arc::new(AtomicBool::new(false));
        let mut actor = actor_with_queue(
            &fake,
            2,
            queue.clone(),
            has_pending.clone(),
            Duration::from_secs(3600),
        );

        actor
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                session_id: Some("s1".into()),
                ..np_default()
            })
            .await?;

        let calls = queue.calls();
        assert_eq!(calls.len(), 1);
        let (sid, pairs) = &calls[0];
        assert_eq!(sid, "s1");
        // Episodes must reach the backend in playback order, even across the
        // season boundary — the player would otherwise watch them out of
        // sequence.
        assert_eq!(pairs, &vec![EpisodeRef::new(1, 8), EpisodeRef::new(2, 1)]);
        // Default fake returns full success → has_pending falls back to false
        assert!(!has_pending.load(Ordering::Relaxed));
        Ok(())
    }

    // Episodes already on disk must not be appended to the play queue —
    // some clients (e.g. Emby) play a single item and resolve "next up"
    // locally, so re-enqueueing existing files fights with the client.
    #[tokio::test]
    #[test_log::test]
    async fn queue_skips_episodes_with_file() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        let mut eps = default_episodes();
        // s01e08 is already in the library
        eps[7]["hasFile"] = true.into();
        fake.add_episodes(eps);

        let queue = Arc::new(FakeQueue::default());
        let has_pending = Arc::new(AtomicBool::new(false));
        let mut actor = actor_with_queue(
            &fake,
            2,
            queue.clone(),
            has_pending.clone(),
            Duration::from_secs(3600),
        );

        actor
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                session_id: Some("s1".into()),
                ..np_default()
            })
            .await?;

        let calls = queue.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "s1");
        assert_eq!(calls[0].1, vec![EpisodeRef::new(2, 1)]);
        Ok(())
    }

    // Partial success keeps remaining pairs owed; subsequent prefetch calls
    // for the same session retry only the still-owed subset.
    #[tokio::test]
    #[test_log::test]
    async fn queue_partial_success_retries() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let queue = Arc::new(FakeQueue::default());
        let has_pending = Arc::new(AtomicBool::new(false));
        let mut actor = actor_with_queue(
            &fake,
            2,
            queue.clone(),
            has_pending.clone(),
            Duration::from_secs(3600),
        );

        // First call: fake returns only s01e08 as success.
        queue.override_next([EpisodeRef::new(1, 8)].into_iter().collect());
        let np = NowPlaying {
            series: Series::Title("TestShow".to_string()),
            episode: 7,
            season: 1,
            session_id: Some("s1".into()),
            ..np_default()
        };
        actor.prefetch(np.clone()).await?;
        assert!(has_pending.load(Ordering::Relaxed));

        // Second call: fake returns full success — only (2, 1) is retried.
        actor.prefetch(np).await?;
        let calls = queue.calls();
        assert_eq!(calls.len(), 2);
        let second_pairs: HashSet<EpisodeRef> = calls[1].1.iter().copied().collect();
        assert_eq!(second_pairs, [EpisodeRef::new(2, 1)].into_iter().collect());
        assert!(!has_pending.load(Ordering::Relaxed));
        Ok(())
    }

    // Stale pending entries are evicted by GC after the TTL elapses, and
    // has_pending flips back to false.
    #[tokio::test]
    #[test_log::test]
    async fn queue_pending_gc() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let queue = Arc::new(FakeQueue::default());
        let has_pending = Arc::new(AtomicBool::new(false));
        let mut actor = actor_with_queue(
            &fake,
            2,
            queue.clone(),
            has_pending.clone(),
            Duration::from_millis(50),
        );

        queue.override_next(HashSet::new());
        actor
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                session_id: Some("s1".into()),
                ..np_default()
            })
            .await?;
        assert!(has_pending.load(Ordering::Relaxed));

        // Wait past TTL, then drive GC by processing a different unrelated event.
        tokio::time::sleep(Duration::from_millis(80)).await;
        // process something that doesn't add to pending — just any np without
        // session_id so the gc still runs.
        actor
            .prefetch(NowPlaying {
                series: Series::Tvdb(99999),
                episode: 1,
                season: 1,
                session_id: None,
                ..np_default()
            })
            .await
            .ok();

        assert!(!has_pending.load(Ordering::Relaxed));
        Ok(())
    }

    fn missing_np() -> NowPlaying {
        NowPlaying {
            series: Series::Title("TestShow".to_string()),
            episode: 7,
            season: 1,
            ..np_default()
        }
    }

    // An episode that was searched but never landed is searched again once the
    // retry interval has elapsed — even though `Seen` blocks the first pass.
    #[tokio::test]
    #[test_log::test]
    async fn retry_searches_again_when_still_missing() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor_with_retry(&fake, 1, Duration::ZERO, Duration::from_secs(3600));
        actor.prefetch(missing_np()).await?;
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [18]})]
        );

        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.prefetch(missing_np()).await?;

        assert_eq!(
            fake.commands(),
            vec![
                json!({"name": "EpisodeSearch", "episodeIds": [18]}),
                json!({"name": "EpisodeSearch", "episodeIds": [18]}),
            ]
        );
        Ok(())
    }

    // Once Sonarr has the file, the episode stops being retried.
    #[tokio::test]
    #[test_log::test]
    async fn retry_stops_when_episode_lands() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor_with_retry(&fake, 1, Duration::ZERO, Duration::from_secs(3600));
        actor.prefetch(missing_np()).await?;
        fake.clear_commands();
        fake.set_has_file(18, true);

        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.prefetch(missing_np()).await?;
        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.prefetch(missing_np()).await?;

        assert!(fake.commands().is_empty());
        Ok(())
    }

    // Retries are paced by `retry_interval`; a poll before it elapses is a no-op.
    #[tokio::test]
    #[test_log::test]
    async fn retry_respects_interval() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor_with_retry(
            &fake,
            1,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        actor.prefetch(missing_np()).await?;
        fake.clear_commands();

        actor.prefetch(missing_np()).await?;

        assert!(fake.commands().is_empty());
        Ok(())
    }

    // An episode already downloading is left alone until it leaves the queue.
    #[tokio::test]
    #[test_log::test]
    async fn retry_skips_queued_episodes() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor_with_retry(&fake, 1, Duration::ZERO, Duration::from_secs(3600));
        actor.prefetch(missing_np()).await?;
        fake.clear_commands();
        fake.enqueue(1234, 18);

        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.prefetch(missing_np()).await?;
        assert!(fake.commands().is_empty());

        // Download fell out of the queue without producing a file → retry resumes.
        fake.clear_queue();
        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.prefetch(missing_np()).await?;
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [18]})]
        );
        Ok(())
    }

    // With retrying disabled the actor behaves exactly as before: one search.
    #[tokio::test]
    #[test_log::test]
    async fn retry_disabled_is_noop() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor(&fake, 1, false);
        actor.prefetch(missing_np()).await?;
        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.prefetch(missing_np()).await?;

        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [18]})]
        );
        Ok(())
    }

    // A watch that expires with episodes still missing re-arms the prefetch, so
    // playing that same episode another day searches again instead of being
    // skipped as already processed.
    #[tokio::test]
    #[test_log::test]
    async fn expired_watch_rearms_prefetch() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor_with_retry(
            &fake,
            1,
            Duration::from_secs(3600),
            Duration::from_millis(50),
        );
        actor.prefetch(missing_np()).await?;
        fake.clear_commands();

        // Playback stops; the watch ages out past the TTL.
        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.gc();

        actor.prefetch(missing_np()).await?;

        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [18]})]
        );
        Ok(())
    }

    // A prefetch whose episodes all landed keeps its `Seen` mark — replaying the
    // episode must not search again.
    #[tokio::test]
    #[test_log::test]
    async fn fulfilled_watch_stays_seen() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor_with_retry(
            &fake,
            1,
            Duration::from_secs(3600),
            Duration::from_millis(50),
        );
        actor.prefetch(missing_np()).await?;
        fake.clear_commands();

        // The episode arrives, so the next poll clears the watch entry.
        fake.set_has_file(18, true);
        actor.prefetch(missing_np()).await?;

        tokio::time::sleep(Duration::from_millis(80)).await;
        actor.gc();
        actor.prefetch(missing_np()).await?;

        assert!(fake.commands().is_empty());
        Ok(())
    }

    // Outstanding retries must not flip `has_pending` — that flag drives the 60s
    // fast poll and belongs to the queue-append feature alone.
    #[tokio::test]
    #[test_log::test]
    async fn retry_does_not_set_has_pending() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        let mut actor = actor_with_retry(&fake, 1, Duration::ZERO, Duration::from_secs(3600));
        actor
            .prefetch(NowPlaying {
                session_id: Some("s1".into()),
                ..missing_np()
            })
            .await?;

        assert!(
            !actor.watching.is_empty(),
            "retry should be tracking s01e08"
        );
        assert!(actor.pending.is_empty(), "no queue configured");
        assert!(!actor.has_pending.load(Ordering::Relaxed));
        Ok(())
    }

    // No queue handle → no append calls; pending stays empty
    #[tokio::test]
    #[test_log::test]
    async fn queue_no_op_without_handle() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        // Default actor has no queue handle
        let mut a = actor(&fake, 2, false);
        a.prefetch(NowPlaying {
            series: Series::Title("TestShow".to_string()),
            episode: 7,
            season: 1,
            session_id: Some("s1".into()),
            ..np_default()
        })
        .await?;

        // No has_pending observable here, but no panic either.
        // The Sonarr search still happened, and that's covered by other tests.
        Ok(())
    }

    fn boosted_user() -> User {
        User {
            name: "Boosted".to_string(),
            id: "42".to_string(),
        }
    }

    /// A library where every episode is on disk but below the boosted
    /// profile's cutoff.
    fn low_quality_episodes() -> Vec<serde_json::Value> {
        let mut eps = Vec::new();
        for s in 1..=2 {
            for e in 1..=8 {
                eps.push(make_episode_with_file(s * 10 + e, 1234, s, e, true, 0));
            }
        }
        eps
    }

    /// Same library, but every file already satisfies the profile.
    fn high_quality_episodes() -> Vec<serde_json::Value> {
        let mut eps = Vec::new();
        for s in 1..=2 {
            for e in 1..=8 {
                eps.push(make_episode_with_file(s * 10 + e, 1234, s, e, false, 1000));
            }
        }
        eps
    }

    fn boosted_np() -> NowPlaying {
        NowPlaying {
            series: Series::Title("TestShow".to_string()),
            episode: 5,
            season: 1,
            user: boosted_user(),
            ..np_default()
        }
    }

    // A boosted user on a low-quality series gets the profile switched, the tag
    // applied, the next N episodes monitored and one EpisodeSearch
    #[tokio::test]
    #[test_log::test]
    async fn boost_upgrades_existing_files() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(low_quality_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(boosted_np())
            .await?;

        let series = fake.series_state(1234);
        assert_eq!(series["qualityProfileId"].as_i64(), Some(9));
        // The tag did not exist and must have been created
        assert_eq!(fake.tags().len(), 1);
        let tag_id = fake.tags()[0]["id"].as_i64().unwrap();
        assert_eq!(fake.tags()[0]["label"].as_str(), Some("hq-boosted"));
        assert_eq!(series["tags"], json!([tag_id]));

        // s01e06 and s01e07 are the next two, both already on disk but below
        // cutoff, so they are monitored and searched individually.
        assert!(fake.episode(16)["monitored"].as_bool().unwrap());
        assert!(fake.episode(17)["monitored"].as_bool().unwrap());
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [16, 17]})]
        );
        Ok(())
    }

    // Episodes already at the profile's cutoff produce no monitor call and no
    // search command
    #[tokio::test]
    #[test_log::test]
    async fn boost_nothing_to_upgrade() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(high_quality_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(boosted_np())
            .await?;

        // The profile was still applied — that is what makes future upgrades
        // possible — but nothing needed searching.
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );
        assert!(fake.commands().is_empty());
        assert!(!fake.episode(16)["monitored"].as_bool().unwrap());
        Ok(())
    }

    // The episode being streamed is never monitored or searched — Sonarr
    // replaces files in place and would kill the playback
    #[tokio::test]
    #[test_log::test]
    async fn boost_never_touches_the_playing_episode() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(low_quality_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        actor_with_boost(&fake, 3, true, boost_rule(&["42"], "HQ-1080p", 3))
            .prefetch(boosted_np())
            .await?;

        // s01e05 is playing
        assert!(!fake.episode(15)["monitored"].as_bool().unwrap());
        for command in fake.commands() {
            let ids = command["episodeIds"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            assert!(
                !ids.contains(&json!(15)),
                "the playing episode must not be searched: {command}"
            );
        }
        Ok(())
    }

    // A boosted series is never season-searched, even with request_seasons on:
    // a season pack upgrade would replace the file being streamed
    #[tokio::test]
    #[test_log::test]
    async fn boost_forces_episode_searches() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        // Missing files, fully aired seasons — without a boost this is exactly
        // the case that produces a SeasonSearch.
        fake.add_episodes(default_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 0));

        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(boosted_np())
            .await?;

        for command in fake.commands() {
            assert_eq!(
                command["name"].as_str(),
                Some("EpisodeSearch"),
                "boosted series must not be season-searched: {command}"
            );
        }
        Ok(())
    }

    // Episodes already in the download queue are not searched again
    #[tokio::test]
    #[test_log::test]
    async fn boost_skips_queued_episodes() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(low_quality_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));
        fake.enqueue(1234, 16);

        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(boosted_np())
            .await?;

        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [17]})]
        );
        Ok(())
    }

    // An existing tag is reused rather than duplicated, and other tags survive
    #[tokio::test]
    #[test_log::test]
    async fn boost_reuses_existing_tag() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_tag(1, "hq-boosted");
        let mut series = default_series();
        series["tags"] = json!([7]);
        fake.add_series(series);
        fake.add_episodes(low_quality_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(boosted_np())
            .await?;

        assert_eq!(fake.tags().len(), 1);
        assert_eq!(fake.series_state(1234)["tags"], json!([7, 1]));
        Ok(())
    }

    // A user without a matching rule keeps the unmodified behaviour: season
    // searches, no profile change, no tag
    #[tokio::test]
    #[test_log::test]
    async fn unboosted_user_unaffected() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        let series = fake.series_state(1234);
        assert_eq!(series["qualityProfileId"].as_i64(), Some(1));
        assert!(series["tags"].is_null());
        assert!(fake.tags().is_empty());
        assert_eq!(
            fake.commands(),
            vec![
                json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 1}),
                json!({"name": "SeasonSearch", "seriesId": 1234, "seasonNumber": 2}),
            ]
        );
        Ok(())
    }

    // An unboosted viewer of an already-boosted series also gets episode
    // searches: a season pack grabbed under the boosted profile would replace
    // the file they are streaming
    #[tokio::test]
    #[test_log::test]
    async fn already_boosted_series_skips_season_search() -> Result<(), Box<dyn std::error::Error>>
    {
        let fake = FakeSonarr::start().await;
        fake.add_tag(1, "hq-boosted");
        let mut series = default_series();
        series["tags"] = json!([1]);
        fake.add_series(series);
        fake.add_episodes(default_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        // The viewer has no rule of their own; the series carries the tag from
        // someone else's session.
        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 5,
                season: 1,
                ..np_default()
            })
            .await?;

        for command in fake.commands() {
            assert_eq!(
                command["name"].as_str(),
                Some("EpisodeSearch"),
                "boosted series must not be season-searched: {command}"
            );
        }
        // The profile is left alone for a user without a rule
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        Ok(())
    }

    // A missing episode inside the boost window is fetched once, not searched
    // by both the fetch and the upgrade pass
    #[tokio::test]
    #[test_log::test]
    async fn boost_does_not_double_search() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        // Not fully aired, so the fetch pass searches episodes rather than
        // seasons and both passes cover the same ids.
        let mut series = default_series();
        series["seasons"][1] = make_season(1, false, false);
        fake.add_series(series);
        fake.add_episodes(default_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2))
            .prefetch(boosted_np())
            .await?;

        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [16, 17]})]
        );
        Ok(())
    }

    // A series held by a second instance is found there
    #[tokio::test]
    #[test_log::test]
    async fn routes_to_the_instance_holding_the_series() -> Result<(), Box<dyn std::error::Error>> {
        let empty = FakeSonarr::start().await;
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(default_episodes());

        actor_with_instances(vec![instance(&empty), instance(&fake)], 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(empty.commands().is_empty());
        assert!(!fake.commands().is_empty());
        Ok(())
    }

    // The library decides which instance handles a session, even when both
    // hold a series of that name
    #[tokio::test]
    #[test_log::test]
    async fn routes_by_library() -> Result<(), Box<dyn std::error::Error>> {
        let tv = FakeSonarr::start().await;
        tv.add_series(default_series());
        tv.add_episodes(default_episodes());

        let anime = FakeSonarr::start().await;
        anime.add_series(default_series());
        anime.add_episodes(default_episodes());

        let instances = vec![
            instance_with(&tv, vec!["Television"], None, Vec::new()),
            instance_with(&anime, vec!["Anime"], None, Vec::new()),
        ];

        actor_with_instances(instances, 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                library: Some("Anime".to_string()),
                ..np_default()
            })
            .await?;

        assert!(tv.commands().is_empty());
        assert!(!anime.commands().is_empty());
        Ok(())
    }

    // With no library filters, the first instance holding the series wins
    #[tokio::test]
    #[test_log::test]
    async fn first_matching_instance_wins() -> Result<(), Box<dyn std::error::Error>> {
        let first = FakeSonarr::start().await;
        first.add_series(default_series());
        first.add_episodes(default_episodes());

        let second = FakeSonarr::start().await;
        second.add_series(default_series());
        second.add_episodes(default_episodes());

        actor_with_instances(vec![instance(&first), instance(&second)], 2, true)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 7,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(!first.commands().is_empty());
        assert!(second.commands().is_empty());
        Ok(())
    }

    // Boost rules are per instance: the same user is boosted on one and not on
    // the other
    #[tokio::test]
    #[test_log::test]
    async fn boost_rules_are_per_instance() -> Result<(), Box<dyn std::error::Error>> {
        let tv = FakeSonarr::start().await;
        tv.add_series(default_series());
        tv.add_episodes(low_quality_episodes());

        let anime = FakeSonarr::start().await;
        anime.add_series(default_series());
        anime.add_episodes(low_quality_episodes());
        anime.add_quality_profile(make_quality_profile(9, "HQ-Anime", 1000));

        let instances = vec![
            instance_with(&tv, vec!["Television"], None, Vec::new()),
            instance_with(
                &anime,
                vec!["Anime"],
                None,
                vec![boost_rule(&["42"], "HQ-Anime", 2)],
            ),
        ];

        actor_with_instances(instances, 2, true)
            .prefetch(NowPlaying {
                library: Some("Anime".to_string()),
                ..boosted_np()
            })
            .await?;

        assert_eq!(
            anime.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );
        assert_eq!(tv.series_state(1234)["qualityProfileId"].as_i64(), Some(1));
        assert!(tv.commands().is_empty());
        Ok(())
    }

    // A quality profile that does not exist in Sonarr fails the boost loudly
    // instead of silently prefetching at the old quality
    #[tokio::test]
    #[test_log::test]
    async fn boost_unknown_quality_profile_errors() {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(low_quality_episodes());

        let result = actor_with_boost(&fake, 2, true, boost_rule(&["42"], "Nonexistent", 2))
            .prefetch(boosted_np())
            .await;

        assert!(result.is_err());
        assert!(fake.commands().is_empty());
    }

    // A dry run reaches the end of the boost path without writing anything to
    // Sonarr
    #[tokio::test]
    #[test_log::test]
    async fn dry_run_makes_no_writes() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(low_quality_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        let instance = super::Instance::new(
            "test".to_string(),
            crate::sonarr::Client::new(fake.url(), "secret", true).unwrap(),
            Vec::new(),
            None,
            vec![boost_rule(&["42"], "HQ-1080p", 2)],
        );

        actor_with_instances(vec![instance], 2, true)
            .prefetch(boosted_np())
            .await?;

        let series = fake.series_state(1234);
        assert_eq!(series["qualityProfileId"].as_i64(), Some(1));
        assert!(series["tags"].is_null());
        assert!(fake.tags().is_empty());
        assert!(fake.commands().is_empty());
        assert!(!fake.episode(16)["monitored"].as_bool().unwrap());
        Ok(())
    }

    // Re-triggering the same episode for the same user is a no-op
    #[tokio::test]
    #[test_log::test]
    async fn boost_deduplicates() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(low_quality_episodes());
        fake.add_quality_profile(make_quality_profile(9, "HQ-1080p", 1000));

        let mut actor = actor_with_boost(&fake, 2, true, boost_rule(&["42"], "HQ-1080p", 2));
        actor.prefetch(boosted_np()).await?;
        actor.prefetch(boosted_np()).await?;

        assert_eq!(fake.commands().len(), 1);
        Ok(())
    }

    // ---- off-season sweep ----

    /// Four seasons (0 specials + 1..3), all fully aired, nothing on disk.
    fn swept_series() -> serde_json::Value {
        make_series(
            1234,
            "TestShow",
            5678,
            &[
                make_season(0, false, true),
                make_season(1, false, true),
                make_season(2, false, true),
                make_season(3, false, true),
            ],
        )
    }

    fn swept_episodes() -> Vec<serde_json::Value> {
        let mut eps = Vec::new();
        for s in 1..=3 {
            for e in 1..=8 {
                eps.push(make_episode(s * 10 + e, 1234, s, e, false));
            }
        }
        eps
    }

    fn actor_with_sweep(
        fake: &FakeSonarr,
        prefetch_num: usize,
        cooldown: Duration,
    ) -> super::Actor {
        actor_with_instances(vec![instance(fake)], prefetch_num, false).with_sweep(Some(cooldown))
    }

    fn seasons_searched(fake: &FakeSonarr) -> Vec<i64> {
        let mut v: Vec<i64> = fake
            .commands()
            .iter()
            .filter(|c| c["name"].as_str() == Some("SeasonSearch"))
            .filter_map(|c| c["seasonNumber"].as_i64())
            .collect();
        v.sort_unstable();
        v
    }

    // The season being streamed must never be season-searched: Sonarr replaces
    // files in place, so a pack would swap out the episode playing right now.
    #[tokio::test]
    #[test_log::test]
    async fn sweep_skips_streaming_season() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(swept_series());
        fake.add_episodes(swept_episodes());

        // The last episode of season 1, so the prefetch window falls entirely
        // into season 2. Season 1 is then excluded *only* by the streaming-season
        // rule — watching mid-season would mask it behind `window_seasons`.
        actor_with_sweep(&fake, 1, Duration::from_secs(3600))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 8,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(
            !seasons_searched(&fake).contains(&1),
            "season 1 is being watched and must not be swept, got {:?}",
            seasons_searched(&fake)
        );
        Ok(())
    }

    // Fully aired seasons outside the prefetch window are backfilled in bulk.
    #[tokio::test]
    #[test_log::test]
    async fn sweep_searches_other_seasons() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(swept_series());
        fake.add_episodes(swept_episodes());

        actor_with_sweep(&fake, 1, Duration::from_secs(3600))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 3,
                season: 1,
                ..np_default()
            })
            .await?;

        assert_eq!(seasons_searched(&fake), vec![2, 3]);
        Ok(())
    }

    // A season swept moments ago is left alone on the next episode.
    #[tokio::test]
    #[test_log::test]
    async fn sweep_respects_cooldown() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(swept_series());
        fake.add_episodes(swept_episodes());

        let mut actor = actor_with_sweep(&fake, 1, Duration::from_secs(3600));
        let np = NowPlaying {
            series: Series::Title("TestShow".to_string()),
            episode: 3,
            season: 1,
            ..np_default()
        };
        actor.prefetch(np.clone()).await?;
        assert_eq!(seasons_searched(&fake), vec![2, 3]);
        fake.clear_commands();

        // A different episode, so `Seen` does not gate the whole prefetch —
        // only the cooldown should hold the sweep back.
        actor.prefetch(NowPlaying { episode: 4, ..np }).await?;

        assert!(
            seasons_searched(&fake).is_empty(),
            "swept again within the cooldown: {:?}",
            seasons_searched(&fake)
        );
        Ok(())
    }

    // Nothing to fetch, or not fully aired, means nothing to sweep.
    #[tokio::test]
    #[test_log::test]
    async fn sweep_skips_complete_and_airing_seasons() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        let mut series = swept_series();
        series["seasons"][2] = make_season(2, false, false); // still airing
        fake.add_series(series);
        let mut eps = swept_episodes();
        for e in &mut eps {
            if e["seasonNumber"].as_i64() == Some(3) {
                e["hasFile"] = true.into(); // already complete
            }
        }
        fake.add_episodes(eps);

        actor_with_sweep(&fake, 1, Duration::from_secs(3600))
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 3,
                season: 1,
                ..np_default()
            })
            .await?;

        assert!(
            seasons_searched(&fake).is_empty(),
            "swept a season that was airing or already complete: {:?}",
            seasons_searched(&fake)
        );
        Ok(())
    }

    // Without the option the command stream is exactly what it was before.
    #[tokio::test]
    #[test_log::test]
    async fn sweep_disabled_by_default() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(swept_series());
        fake.add_episodes(swept_episodes());

        actor(&fake, 1, false)
            .prefetch(NowPlaying {
                series: Series::Title("TestShow".to_string()),
                episode: 3,
                season: 1,
                ..np_default()
            })
            .await?;

        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [14]})]
        );
        Ok(())
    }

    // ---- restoring boosted series ----

    const WEBDL: (i32, &str) = (3, "WEBDL-1080p");
    const REMUX: (i32, &str) = (20, "Remux-1080p");

    /// `WEB-1080p` (ID 1, the series' own) does not allow Remux; `HQ-1080p`
    /// (ID 9, the boost) does.
    fn add_restore_profiles(fake: &FakeSonarr) {
        fake.add_quality_profile(make_quality_profile_with_items(
            1,
            "WEB-1080p",
            WEBDL.0,
            &[(REMUX.0, REMUX.1, false), (WEBDL.0, WEBDL.1, true)],
        ));
        fake.add_quality_profile(make_quality_profile_with_items(
            9,
            "HQ-1080p",
            REMUX.0,
            &[(WEBDL.0, WEBDL.1, true), (REMUX.0, REMUX.1, true)],
        ));
    }

    /// Every episode on disk as WEB-DL, below the boosted profile's cutoff.
    fn web_episodes() -> Vec<serde_json::Value> {
        let mut eps = Vec::new();
        for s in 1..=2 {
            for e in 1..=8 {
                eps.push(make_episode_with_quality(
                    s * 10 + e,
                    1234,
                    s,
                    e,
                    WEBDL,
                    true,
                ));
            }
        }
        eps
    }

    fn restore_rule(users: &[&str], restore_profile: Option<&str>) -> boost::Rule {
        boost::Rule::from(crate::config::Boost {
            users: users.iter().map(ToString::to_string).collect(),
            quality_profile: "HQ-1080p".to_string(),
            prefetch_num: 2,
            tag: "hq-boosted".to_string(),
            // Long, to show the first restore search ignores it and repeats
            // honour it.
            search_cooldown: 3600,
            // Clamped to `pending_ttl`, which the tests keep tiny.
            restore_after: Some(0),
            restore_profile: restore_profile.map(ToString::to_string),
        })
    }

    fn actor_with_restore(fake: &FakeSonarr, rule: boost::Rule) -> super::Actor {
        let mut actor = actor_with_boost(fake, 2, false, rule);
        actor.pending_ttl = Duration::from_millis(50);
        actor
    }

    async fn go_idle() {
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    fn watching(user: User, season: i32, episode: i32) -> NowPlaying {
        NowPlaying {
            series: Series::Title("TestShow".to_string()),
            season,
            episode,
            user,
            ..np_default()
        }
    }

    /// The labels of the series' tags, sorted.
    fn series_tags(fake: &FakeSonarr) -> Vec<String> {
        let tags = fake.tags();
        let mut labels: Vec<String> = fake.series_state(1234)["tags"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|id| tags.iter().find(|t| &t["id"] == id))
            .filter_map(|t| t["label"].as_str().map(ToString::to_string))
            .collect();
        labels.sort();
        labels
    }

    // The whole cycle: watching s01e03 then s01e05 boosts the series and
    // remembers its profile; once idle it is switched back and the finished
    // episode holding a boosted file is searched; once that file is replaced
    // the tags are removed
    #[tokio::test]
    #[test_log::test]
    async fn restore_after_watching() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        let mut actor = actor_with_restore(&fake, restore_rule(&["42"], None));

        actor.prefetch(watching(boosted_user(), 1, 3)).await?;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );
        assert_eq!(
            series_tags(&fake),
            ["hq-boosted", "prefetcharr-restore-1-web-1080p"]
        );

        // The upgrades of s01e04 and s01e05 land. Sonarr reports them below
        // the cutoff of WEB-1080p, as it does once Remux is ranked below it.
        fake.replace_file(14, REMUX, true);
        fake.replace_file(15, REMUX, true);
        actor.prefetch(watching(boosted_user(), 1, 5)).await?;
        fake.replace_file(16, REMUX, true);
        fake.replace_file(17, REMUX, true);
        fake.clear_commands();

        // Not idle yet: nothing happens
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );
        assert!(fake.commands().is_empty());

        go_idle().await;
        actor.restore_idle().await;

        // Back on WEB-1080p. Only s01e04 is searched: s01e01-03 still hold
        // WEB-DL, s01e05 is where the viewer stopped, s01e06/07 are unwatched.
        // It was searched moments ago by the boost, and still goes out.
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [14]})]
        );
        assert!(fake.episode(14)["monitored"].as_bool().unwrap());
        // Not finished yet, so still tagged
        assert_eq!(
            series_tags(&fake),
            ["hq-boosted", "prefetcharr-restore-1-web-1080p"]
        );

        // Nothing landed yet: the repeat waits out the search cooldown
        fake.clear_commands();
        actor.restore_idle().await;
        assert!(fake.commands().is_empty());

        // The WEB-DL release is imported
        fake.replace_file(14, WEBDL, false);
        actor.restore_idle().await;
        assert!(series_tags(&fake).is_empty());
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        assert!(fake.commands().is_empty());

        // And the series is no longer followed
        actor.restore_idle().await;
        assert!(actor.boosted.is_empty());
        Ok(())
    }

    // Anybody watching the series, boosted or not, holds the restore off
    #[tokio::test]
    #[test_log::test]
    async fn restore_waits_while_anyone_watches() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        let mut actor = actor_with_restore(&fake, restore_rule(&["42"], None));
        actor.pending_ttl = Duration::from_millis(300);

        actor.prefetch(watching(boosted_user(), 1, 5)).await?;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let other = User {
            name: "Other".to_string(),
            id: "7".to_string(),
        };
        actor.prefetch(watching(other, 1, 2)).await?;
        tokio::time::sleep(Duration::from_millis(200)).await;

        // 400ms since the boost, but only 200ms since anybody watched
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );

        tokio::time::sleep(Duration::from_millis(150)).await;
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        Ok(())
    }

    // With two boosted viewers, only what both have finished is restored
    #[tokio::test]
    #[test_log::test]
    async fn restore_waits_for_every_boosted_viewer() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        let mut episodes = web_episodes();
        for (index, id) in [(0, 11), (1, 12), (2, 13), (3, 14)] {
            episodes[index] = make_episode_with_quality(id, 1234, 1, id - 10, REMUX, true);
        }
        fake.add_episodes(episodes);
        add_restore_profiles(&fake);
        let mut actor = actor_with_restore(&fake, restore_rule(&["42", "43"], None));

        let behind = User {
            name: "Behind".to_string(),
            id: "43".to_string(),
        };
        actor.prefetch(watching(boosted_user(), 1, 5)).await?;
        actor.prefetch(watching(behind, 1, 3)).await?;
        fake.clear_commands();

        go_idle().await;
        actor.restore_idle().await;

        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [11, 12]})]
        );
        Ok(())
    }

    // When Sonarr ranks the boosted file above the restored profile's cutoff
    // it would never replace it, so nothing is searched and the series stays
    // tagged — until the profile is fixed
    #[tokio::test]
    #[test_log::test]
    async fn restore_needs_boosted_quality_ranked_below_cutoff()
    -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        let mut actor = actor_with_restore(&fake, restore_rule(&["42"], None));

        actor.prefetch(watching(boosted_user(), 1, 3)).await?;
        // Under WEB-1080p as Sonarr ships it, Remux ranks above WEB-DL
        fake.replace_file(11, REMUX, false);
        fake.clear_commands();

        go_idle().await;
        actor.restore_idle().await;
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        assert!(fake.commands().is_empty());
        assert_eq!(
            series_tags(&fake),
            ["hq-boosted", "prefetcharr-restore-1-web-1080p"]
        );

        // The user drags Remux below WEB-DL in the profile
        fake.replace_file(11, REMUX, true);
        actor.restore_idle().await;
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [11]})]
        );
        Ok(())
    }

    // A series boosted before restoring was enabled has no record of its
    // previous profile; `restore_profile` stands in for it
    #[tokio::test]
    #[test_log::test]
    async fn restore_falls_back_to_restore_profile() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        let mut series = default_series();
        series["qualityProfileId"] = json!(9);
        series["tags"] = json!([5]);
        fake.add_series(series);
        fake.add_tag(5, "hq-boosted");
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        let mut actor = actor_with_restore(&fake, restore_rule(&["42"], Some("web-1080p")));

        actor.prefetch(watching(boosted_user(), 1, 3)).await?;
        // Already on the boosted profile, so there was nothing to remember
        assert_eq!(series_tags(&fake), ["hq-boosted"]);

        go_idle().await;
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        Ok(())
    }

    // Without a record and without `restore_profile` the series is left alone
    #[tokio::test]
    #[test_log::test]
    async fn restore_unknown_previous_profile() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        let mut series = default_series();
        series["qualityProfileId"] = json!(9);
        series["tags"] = json!([5]);
        fake.add_series(series);
        fake.add_tag(5, "hq-boosted");
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        let mut actor = actor_with_restore(&fake, restore_rule(&["42"], None));

        actor.prefetch(watching(boosted_user(), 1, 3)).await?;
        fake.clear_commands();

        go_idle().await;
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );
        assert_eq!(series_tags(&fake), ["hq-boosted"]);
        assert!(fake.commands().is_empty());
        assert!(actor.boosted.is_empty());
        Ok(())
    }

    // A profile changed by hand in Sonarr since the boost wins
    #[tokio::test]
    #[test_log::test]
    async fn restore_leaves_profile_changed_by_hand() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        fake.add_quality_profile(make_quality_profile(7, "Any", 0));
        let mut actor = actor_with_restore(&fake, restore_rule(&["42"], None));

        actor.prefetch(watching(boosted_user(), 1, 3)).await?;
        fake.set_quality_profile(1234, 7);
        fake.clear_commands();

        go_idle().await;
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(7)
        );
        assert!(fake.commands().is_empty());
        Ok(())
    }

    // Coming back to the series mid-restore boosts it again, and the restore
    // later covers the further progress
    #[tokio::test]
    #[test_log::test]
    async fn boosted_again_during_restore() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        let mut actor = actor_with_restore(&fake, restore_rule(&["42"], None));

        actor.prefetch(watching(boosted_user(), 1, 3)).await?;
        fake.replace_file(14, REMUX, true);
        fake.replace_file(15, REMUX, true);
        go_idle().await;
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );

        actor.prefetch(watching(boosted_user(), 1, 6)).await?;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );
        // The restore tag still names the original profile, not the boost
        assert_eq!(
            series_tags(&fake),
            ["hq-boosted", "prefetcharr-restore-1-web-1080p"]
        );
        fake.clear_commands();

        go_idle().await;
        actor.restore_idle().await;
        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        assert_eq!(
            fake.commands(),
            vec![json!({"name": "EpisodeSearch", "episodeIds": [14, 15]})]
        );
        Ok(())
    }

    // Without `restore_after` a boost stays as it always did: no extra tag,
    // no profile switched back
    #[tokio::test]
    #[test_log::test]
    async fn restore_disabled_by_default() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        fake.add_episodes(web_episodes());
        add_restore_profiles(&fake);
        let mut rule = restore_rule(&["42"], None);
        rule.restore_after = None;
        let mut actor = actor_with_restore(&fake, rule);

        actor.prefetch(watching(boosted_user(), 1, 5)).await?;
        go_idle().await;
        actor.restore_idle().await;

        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(9)
        );
        assert_eq!(series_tags(&fake), ["hq-boosted"]);
        assert!(actor.boosted.is_empty());
        Ok(())
    }

    // A dry run walks through the restore without writing anything
    #[tokio::test]
    #[test_log::test]
    async fn restore_dry_run_makes_no_writes() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeSonarr::start().await;
        fake.add_series(default_series());
        let mut episodes = web_episodes();
        episodes[0] = make_episode_with_quality(11, 1234, 1, 1, REMUX, false);
        fake.add_episodes(episodes);
        add_restore_profiles(&fake);

        let instance = super::Instance::new(
            "test".to_string(),
            crate::sonarr::Client::new(fake.url(), "secret", true).unwrap(),
            Vec::new(),
            None,
            vec![restore_rule(&["42"], Some("WEB-1080p"))],
        );
        let mut actor = actor_with_instances(vec![instance], 2, false);
        actor.pending_ttl = Duration::from_millis(50);

        actor.prefetch(watching(boosted_user(), 1, 3)).await?;
        go_idle().await;
        actor.restore_idle().await;

        assert_eq!(
            fake.series_state(1234)["qualityProfileId"].as_i64(),
            Some(1)
        );
        assert!(fake.series_state(1234)["tags"].is_null());
        assert!(fake.tags().is_empty());
        assert!(fake.commands().is_empty());
        assert!(actor.boosted.is_empty());
        Ok(())
    }
}
