use super::*;
use crate::entities::{
    account_migration::ArchiveBoard,
    devices::{
        compatibility::LinkCompatibility, environment::DeviceEnvironment, payload::Declaration,
        topics::Direction, unit::UnitTelemetry,
    },
    identity::accounts::UserProfile,
    notifications::NotificationSettings,
    repositories::{CredentialStatus, RepositoryCredential},
};
use crate::use_cases::{
    dashboards::management::validate_timing,
    devices::{
        environment::{EnvironmentStore, FirmwareCredentials, UnitEnvironments},
        manifest::ManifestFile,
        unit_management::ProcessorNotifier,
    },
    identity::icons::IconImages,
    repositories::{
        RepositoryTags,
        mutation::{RepositoryFront, TaggedManifestReader},
    },
    telemetry::configuration::RepositoryDefinitions,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};

fn environment_issue(
    definition: &Manifest,
    error: crate::entities::devices::literal::LiteralError,
) -> Fault {
    use crate::entities::devices::literal::LiteralProblem;
    let Some(name) = error.field().filter(|name| {
        definition.environment().contains_key(*name)
            && !name.starts_with("PU_")
            && name.len() <= 64
            && !AccountArchive::valid_key(name)
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    }) else {
        return invalid("Unit environment differs from its manifest");
    };
    let reason = match error.problem() {
        LiteralProblem::Type { .. } => "Use the type declared in unit.yml",
        LiteralProblem::NumberRange { .. } | LiteralProblem::ItemRange { .. } => {
            "Use a value within the limits declared in unit.yml"
        }
        LiteralProblem::MaxLength { .. } | LiteralProblem::MaxBytes { .. } => {
            "Reduce the value to the size allowed by unit.yml"
        }
        LiteralProblem::Enum => "Choose a value listed in unit.yml",
        _ => "Check the variable against unit.yml and export again",
    };
    Fault::invalid(
        ErrorCode::AccountArchiveInvalid,
        format!(".env {name}: {reason}"),
    )
}

impl<
    R: EnvironmentStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
> RestoreEnvironment for Arc<UnitEnvironments<R, W, M, C, T>>
{
    async fn restore(
        &self,
        unit: &mut ArchiveUnit,
        definition: &Manifest,
        tag: &str,
    ) -> Result<(), ApplicationError> {
        let mut env = DeviceEnvironment::defaults(definition);
        if let Some(text) = unit.environment.take() {
            let mut edits: Map<String, Value> =
                serde_json::from_str(&text).map_err(|_| invalid("Invalid Unit environment"))?;
            clear_runtime(&mut edits);
            env.apply_edits(definition, edits)
                .map_err(|error| environment_issue(definition, error))?;
        }
        for var in [RuntimeVariable::SigningKey, RuntimeVariable::EncryptionKey] {
            let name = var.name();
            if let Some(value) = env.0.get(name) {
                if !value
                    .as_str()
                    .is_some_and(|s| STANDARD.decode(s).is_ok_and(|bytes| bytes.len() == 32))
                {
                    return Err(invalid("Invalid Unit key").into());
                }
            } else {
                env.0.insert(
                    name.into(),
                    Value::String(self.credentials.random_unit_key()?),
                );
            }
        }
        let intervals = self.store.firmware_intervals().await?;
        env.0.extend(self.runtime(unit.uuid, tag, &intervals)?);
        env.validate(definition)
            .map_err(|error| environment_issue(definition, error))?;
        env.0.shift_remove(RuntimeVariable::TagVersion.name());
        unit.environment = Some(self.cipher.encrypt(&Value::Object(env.0).to_string())?);
        unit.storage = unit
            .storage
            .as_deref()
            .map(|text| self.cipher.encrypt(text))
            .transpose()?;
        Ok(())
    }
}

struct Version {
    repo: Uuid,
    name: String,
    branches: Arc<[String]>,
    manifest: Arc<Manifest>,
}
struct Topic {
    uuid: Uuid,
    direction: Direction,
    declaration: Arc<Declaration>,
}

#[derive(Default)]
struct References {
    ids: HashMap<Uuid, Uuid>,
    topics: HashMap<Uuid, Topic>,
    versions: HashMap<Uuid, Version>,
}

impl References {
    fn allocate(&mut self, old: Uuid) -> Result<Uuid, Fault> {
        let new = Uuid::new_v4();
        if old.is_nil() || self.ids.insert(old, new).is_some() {
            return Err(invalid("Invalid or duplicate identifier in archive"));
        }
        Ok(new)
    }

    fn unit(&mut self, unit: &mut ArchiveUnit, limits: &RestoreLimits) -> Result<&Version, Fault> {
        unit.uuid = self.allocate(unit.uuid)?;
        let version = self
            .versions
            .get(&unit.selected_tag)
            .ok_or_else(|| invalid("Missing selected tag"))?;
        if !NamePolicy::allows(&unit.name) {
            return Err(invalid("Invalid Unit name"));
        }
        if version.repo != unit.repo {
            return Err(invalid("The selected tag belongs to another repository"));
        }
        if !version.branches.contains(&unit.branch) {
            return Err(invalid(
                "The selected tag is unavailable on the target branch",
            ));
        }
        if unit
            .current_tag
            .is_some_and(|tag| self.versions.get(&tag).is_none_or(|v| v.repo != unit.repo))
        {
            return Err(invalid(
                "The current tag is missing or belongs to another repository",
            ));
        }
        if unit.unit_ios.len() != version.manifest.topic_count() {
            return Err(invalid(
                "The UnitIO count differs from the selected unit.yml",
            ));
        }
        if unit.automatic && unit.asset.is_none() {
            return Err(invalid("Automatic updates require a release asset"));
        }
        if unit
            .storage
            .as_ref()
            .is_some_and(|text| text.chars().count() > limits.secret)
        {
            return Err(invalid("Unit storage exceeds the instance limit"));
        }
        if unit
            .environment
            .as_ref()
            .is_some_and(|text| text.chars().count() > limits.secret)
        {
            return Err(invalid("The Unit environment exceeds the instance limit"));
        }
        if let Some(state) = &unit.state {
            if state.len() > limits.state {
                return Err(invalid("The Unit state exceeds the instance limit"));
            }
            if UnitTelemetry::from_stored_report(state).is_none() {
                return Err(invalid("Invalid Unit state report"));
            }
        }
        let mut names = HashSet::new();
        for io in &mut unit.unit_ios {
            let declaration = version
                .manifest
                .topics(io.direction)
                .get(&io.topic)
                .ok_or_else(|| invalid("UnitIO differs from the selected manifest"))?;
            let uuid = Uuid::new_v4();
            if io.uuid.is_nil() || self.ids.insert(io.uuid, uuid).is_some() {
                return Err(invalid("Invalid or duplicate UnitIO identifier"));
            }
            if !names.insert((io.direction, &io.topic)) {
                return Err(invalid("Duplicate UnitIO topic"));
            }
            if (!io.signals.is_empty()
                && (io.direction != Direction::Input
                    || version.manifest.is_reserved_input(&io.topic)))
                || io
                    .signals
                    .iter()
                    .any(|signal| signal.name.trim().is_empty())
            {
                return Err(invalid("Invalid saved input signals"));
            }
            self.topics.insert(
                io.uuid,
                Topic {
                    uuid,
                    direction: io.direction,
                    declaration: declaration.clone(),
                },
            );
            io.uuid = uuid;
        }
        Ok(version)
    }

    fn topic(&self, id: Uuid, direction: Direction) -> Result<&Topic, Fault> {
        self.topics
            .get(&id)
            .filter(|topic| topic.direction == direction)
            .ok_or_else(|| {
                invalid(match direction {
                    Direction::Input => {
                        "The link input is missing from the archive or is not an input"
                    }
                    Direction::Output => {
                        "The link output is missing from the archive or is not an output"
                    }
                })
            })
    }

    async fn links(
        &self,
        links: &mut [ArchiveLink],
        definitions: &impl RepositoryDefinitions,
    ) -> Result<(), ApplicationError> {
        let mut pairs = HashSet::new();
        let mut seen = HashSet::new();
        for link in &*links {
            let from = self.topic(link.output, Direction::Output)?;
            let to = self.topic(link.input, Direction::Input)?;
            if !seen.insert((link.output, link.input)) {
                return Err(invalid("Duplicate internal link").into());
            }
            pairs.extend(LinkCompatibility::required_conversions(
                &from.declaration,
                &to.declaration,
            ));
        }
        let conversions = definitions.conversions(pairs).await?;
        for link in links {
            let from = self.topic(link.output, Direction::Output)?;
            let to = self.topic(link.input, Direction::Input)?;
            if LinkCompatibility::compare(&from.declaration, &to.declaration, &conversions)
                .issue
                .is_some()
            {
                return Err(invalid("Incompatible internal link").into());
            }
            link.output = from.uuid;
            link.input = to.uuid;
        }
        Ok(())
    }

    fn dashboards(
        &mut self,
        boards: Vec<ArchiveBoard>,
        creator: Uuid,
        limits: &RestoreLimits,
    ) -> Result<Vec<Dashboard>, Fault> {
        for board in &boards {
            self.allocate(board.uuid)?;
            for tile in &board.tiles {
                self.allocate(tile.uuid)?;
            }
        }
        let mut result = Vec::new();
        for board in boards {
            if !Dashboard::permitted_name(&board.name) || board.tiles.len() > Dashboard::MAX_TILES {
                return Err(invalid("Invalid dashboard"));
            }
            validate_timing(board.time_range_seconds, board.refresh_seconds)
                .map_err(|error| dashboard_issue(&board.name, board.uuid, &error.message))?;
            let mut target = Dashboard::new(board.name, creator, Utc::now().naive_utc());
            target.uuid = self.ids[&board.uuid];
            target.time_range_seconds = board.time_range_seconds;
            target.refresh_seconds = board.refresh_seconds;
            for mut tile in board.tiles {
                tile.uuid = self.ids[&tile.uuid];
                let mut pending = HashMap::new();
                for hint in &mut tile.pending_bindings {
                    let key = Uuid::new_v4();
                    if self.topics.contains_key(&hint.key)
                        || pending.insert(hint.key, key).is_some()
                    {
                        return Err(dashboard_issue(
                            &target.name,
                            target.uuid,
                            "Invalid pending binding",
                        ));
                    }
                    hint.key = key;
                }
                let binding = |id: Uuid, input: bool| {
                    pending
                        .get(&id)
                        .copied()
                        .or_else(|| {
                            self.topics
                                .get(&id)
                                .filter(|io| !input || io.direction == Direction::Input)
                                .map(|io| io.uuid)
                        })
                        .ok_or_else(|| {
                            dashboard_issue(&target.name, target.uuid, "Invalid dashboard source")
                        })
                };
                for source in &mut tile.sources {
                    source.unit_io_uuid = binding(source.unit_io_uuid, false)?;
                }
                if let Some(control) = &mut tile.control {
                    control.unit_io_uuid = binding(control.unit_io_uuid, true)?;
                    for command in control
                        .buttons
                        .iter_mut()
                        .flat_map(|button| &mut button.linked_commands)
                    {
                        command.unit_io_uuid = binding(command.unit_io_uuid, true)?;
                    }
                }
                tile.validate(limits.sources)
                    .map_err(|reason| dashboard_issue(&target.name, target.uuid, reason))?;
                target.tiles.push(tile);
            }
            result.push(target);
        }
        Ok(result)
    }
}

async fn icon(images: &impl IconImages, encoded: &str) -> Result<IconContent, ApplicationError> {
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| invalid("Invalid account image"))?;
    if bytes.len() > IconContent::MAX_BYTES {
        return Err(invalid("Image exceeds the instance limit").into());
    }
    images
        .read(bytes)
        .await
        .map_err(|_| invalid("Invalid account image").into())
}

fn repository_reason(error: &ApplicationError) -> &'static str {
    let ApplicationError::Fault(fault) = error else {
        return "Cannot read or prepare repository data";
    };
    match fault.code {
        ErrorCode::AccountArchiveInvalid => match &fault.message {
            std::borrow::Cow::Borrowed(reason) => reason,
            _ => "Invalid repository in archive",
        },
        ErrorCode::GitPlatformTimeout => "Git hosting request timed out",
        ErrorCode::GitPlatformRequestFailed => "Git hosting request failed",
        ErrorCode::GitPlatformInvalidCredentials => "Git hosting denied access. Check credentials",
        ErrorCode::GitPlatformRateLimit => "Git hosting API rate limit exceeded",
        ErrorCode::GitRepoNotExist => "Git resource not found or inaccessible",
        ErrorCode::GitRepoUnitManifestInvalid => "Invalid unit.yml",
        ErrorCode::GitRepoUnitManifestTooLarge => "unit.yml exceeds the size limit",
        ErrorCode::GitRepoTooLarge | ErrorCode::HttpResultTooLarge => {
            "Git data exceeds the instance limit"
        }
        ErrorCode::HttpCapacity => "Git hosting request capacity exceeded",
        _ => "Repository validation failed",
    }
}

struct RepositoryChecks<'a> {
    refs: References,
    urls: HashSet<String>,
    units: HashSet<Uuid>,
    assets: HashMap<(Uuid, Uuid), HashSet<&'a str>>,
    budget: usize,
    tag: Option<String>,
    asset: Option<&'a str>,
}

impl<'a> RepositoryChecks<'a> {
    fn new(units: &'a [ArchiveUnit]) -> Self {
        let mut assets = HashMap::<_, HashSet<_>>::new();
        for unit in units {
            if let Some(name) = unit.asset.as_deref() {
                assets
                    .entry((unit.repo, unit.selected_tag))
                    .or_default()
                    .insert(name);
            }
        }
        Self {
            refs: References::default(),
            urls: HashSet::new(),
            units: units.iter().map(|unit| unit.repo).collect(),
            assets,
            budget: RepositorySnapshot::MAX_BYTES,
            tag: None,
            asset: None,
        }
    }
}

impl<
    R: MigrationStore,
    A,
    V: RepositoryCredentialVault,
    G: ArchiveGit,
    M: TaggedManifestReader,
    E,
    I: IconImages,
    D,
    N,
> ImportAccount<R, A, V, G, M, E, I, D, N>
{
    async fn prepare_repository(
        &self,
        creator: Uuid,
        repo: ArchiveRepo,
        checks: &mut RepositoryChecks<'_>,
    ) -> Result<RestoreRepo, ApplicationError> {
        if !RepositoryAddress::is_valid(&repo.url) {
            return Err(invalid("Invalid repository URL").into());
        }
        if !checks.urls.insert(repo.url.clone()) {
            return Err(invalid("Duplicate repository in archive").into());
        }
        if repo.tags.is_empty() || !checks.units.contains(&repo.uuid) {
            return Err(invalid("Missing tags or units in archive").into());
        }
        if repo.public == repo.credentials.is_some() {
            return Err(invalid("Credentials do not match repository visibility").into());
        }
        checks.refs.allocate(repo.uuid)?;
        let previous = self.store.existing_repo(&repo.url).await?;
        if let Some(existing) = &previous {
            if existing.blocked {
                return Err(invalid("Repository is blocked on this instance").into());
            }
            if existing.public != repo.public || existing.platform != repo.platform.as_wire() {
                return Err(invalid(
                    "Repository visibility or Git platform differs on this instance",
                )
                .into());
            }
        }
        let encrypted_credentials = if let Some(credentials) = &repo.credentials {
            if credentials.username.is_empty() || credentials.pat_token.is_empty() {
                return Err(invalid("Invalid private repository credentials").into());
            }
            let mut entries = self
                .vault
                .open(
                    previous
                        .as_ref()
                        .and_then(|r| r.encrypted_credentials.as_deref()),
                )
                .map_err(|_| {
                    invalid("Could not read the saved Git credentials on this instance")
                })?;
            entries.set(
                creator,
                RepositoryCredential {
                    credentials: credentials.clone(),
                    status: CredentialStatus::Valid,
                },
            );
            Some(
                self.vault
                    .seal(&entries)
                    .map_err(|_| invalid("Could not encrypt Git credentials on this instance"))?,
            )
        } else {
            None
        };
        let mut wanted = HashMap::new();
        for tag in &repo.tags {
            checks.refs.allocate(tag.uuid)?;
            if tag.name.is_empty() || wanted.insert(tag.name.as_str(), tag.uuid).is_some() {
                return Err(invalid("Missing or duplicate tag name").into());
            }
        }
        let snapshot = self.git.read_repo(&repo).await?;
        let mut tags = Vec::with_capacity(wanted.len());
        let mut front = RepositoryFront::default();
        let now = Utc::now();
        for group in snapshot.tag_groups {
            let mut matches = group
                .tags
                .into_iter()
                .filter_map(|tag| wanted.remove(tag.tag_name.as_str()).map(|uuid| (uuid, tag)))
                .peekable();
            let Some((_, first)) = matches.peek() else {
                continue;
            };
            checks.tag = Some(first.tag_name.clone());
            let bytes = group
                .unit_yml_file
                .ok_or_else(|| invalid("Tag has no unit.yml"))?;
            ManifestFile::validate_size(bytes.len())?;
            if bytes.len() > checks.budget {
                checks.budget = 0;
                return Err(invalid("Verified Git data exceeds the instance limit").into());
            }
            checks.budget -= bytes.len();
            let manifest = Arc::new(self.manifests.parse(bytes.clone()).await?);
            let content = Arc::new(bytes);
            let branches: Arc<[String]> = group.available_branches.into();
            for (uuid, tag) in matches {
                let published = tag.release_publish_datetime.is_some_and(|date| date <= now);
                for name in checks
                    .assets
                    .remove(&(repo.uuid, uuid))
                    .into_iter()
                    .flatten()
                {
                    checks.tag = Some(tag.tag_name.clone());
                    checks.asset = Some(name);
                    if !published {
                        return Err(invalid("Release is not published").into());
                    }
                    let asset = tag
                        .assets
                        .iter()
                        .flatten()
                        .find(|asset| asset.name == name)
                        .ok_or_else(|| invalid("Release asset is missing"))?;
                    self.git.check_asset(&repo, asset).await?;
                    checks.asset = None;
                }
                front.consider(&tag, &branches, &manifest, now);
                checks.refs.versions.insert(
                    uuid,
                    Version {
                        repo: repo.uuid,
                        branches: branches.clone(),
                        name: tag.tag_name.clone(),
                        manifest: manifest.clone(),
                    },
                );
                tags.push(RestoreTag {
                    uuid,
                    tag,
                    branches: branches.clone(),
                    manifest: content.clone(),
                });
            }
        }
        checks.tag = None;
        if let Some(name) = wanted.keys().min() {
            checks.tag = Some((*name).to_owned());
            return Err(invalid("Repository tag is no longer available").into());
        }
        let generated = self.images.generate(repo.url.clone()).await?;
        Ok(RestoreRepo {
            data: repo,
            previous,
            encrypted_credentials,
            tags,
            icon: generated,
            branches: snapshot.branches,
            search: front.search,
            latest_release: front.latest_release,
        })
    }
}

impl<
    R: MigrationStore,
    A: ArchiveCodec,
    V: RepositoryCredentialVault,
    G: ArchiveGit,
    M: TaggedManifestReader,
    E: RestoreEnvironment,
    I: IconImages,
    D: RepositoryDefinitions,
    N: ProcessorNotifier,
> Import for ImportAccount<R, A, V, G, M, E, I, D, N>
{
    async fn execute(
        &self,
        slot: &MigrationSlot,
        task: Uuid,
        file: Vec<u8>,
        key: String,
    ) -> Result<(), ApplicationError> {
        validate_upload(&file, &key)?;
        let creator = slot.creator;
        let archive = self
            .archive
            .unpack(file, key)
            .await
            .map_err(|error| transfer_failure(error, "Could not read the account archive"))?;
        if archive.format_version != AccountArchive::VERSION {
            return Err(invalid("This account archive version is not supported").into());
        }
        if !NotificationSettings::valid_schedule(&archive.profile.schedule) {
            return Err(invalid("Invalid notification schedule in the archived profile").into());
        }
        if archive
            .profile
            .language
            .as_deref()
            .is_some_and(|language| !UserProfile::LANGUAGES.contains(&language))
        {
            return Err(invalid("Unsupported language in the archived profile").into());
        }
        if archive
            .profile
            .time_zone
            .is_some_and(|offset| !UserProfile::TIME_ZONES.contains(&offset))
        {
            return Err(invalid("Unsupported time zone in the archived profile").into());
        }
        if archive
            .profile
            .font
            .as_deref()
            .is_some_and(|font| !UserProfile::FONTS.contains(&font))
        {
            return Err(invalid("Unsupported font in the archived profile").into());
        }
        if archive
            .profile
            .login
            .as_deref()
            .is_some_and(|login| !NamePolicy::allows(login))
        {
            return Err(invalid("Invalid login in the archived profile").into());
        }
        let limits = self.store.restore_limits().await.map_err(|_| {
            Fault::invalid(
                ErrorCode::AccountArchiveUnavailable,
                "Could not read the data limits on this instance",
            )
        })?;
        let profile_icon = icon(&self.images, &archive.profile.icon).await?;
        let mut checks = RepositoryChecks::new(&archive.units);
        let mut repositories = Vec::new();
        let mut failures = Vec::new();
        for repo in archive.repositories {
            let name = repository_name(&repo);
            match self.prepare_repository(creator, repo, &mut checks).await {
                Ok(repo) => repositories.push(repo),
                Err(error) => {
                    let reason = repository_reason(&error);
                    failures.push(repository_issue(
                        &name,
                        checks.tag.as_deref(),
                        checks.asset,
                        reason,
                    ));
                    if matches!(error, ApplicationError::Internal(_)) || checks.budget == 0 {
                        break;
                    }
                }
            }
            checks.tag = None;
            checks.asset = None;
        }
        if !failures.is_empty() {
            return Err(
                Fault::invalid(ErrorCode::AccountArchiveInvalid, failures.join("\n")).into(),
            );
        }
        let mut refs = checks.refs;
        let mut units = Vec::new();
        for mut unit in archive.units {
            let original = unit.uuid;
            let version = refs
                .unit(&mut unit, &limits)
                .map_err(|error| unit_issue(&unit.name, original, &error.message))?;
            let image = icon(&self.images, &unit.icon).await.map_err(|error| {
                let fault = transfer_failure(error, "Could not read the Unit image");
                unit_issue(&unit.name, original, &fault.message)
            })?;
            self.environments
                .restore(&mut unit, &version.manifest, &version.name)
                .await
                .map_err(|error| {
                    let fault =
                        transfer_failure(error, "Could not prepare the new environment or storage");
                    unit_issue(&unit.name, original, &fault.message)
                })?;
            units.push(RestoreUnit {
                data: unit,
                icon: image,
            });
        }
        let mut links = archive.links;
        refs.links(&mut links, &self.definitions)
            .await
            .map_err(|error| transfer_failure(error, "Could not check the internal links"))?;
        let dashboards = refs.dashboards(archive.dashboards, creator, &limits)?;
        self.store
            .restore_account(
                creator,
                task,
                RestorePlan {
                    profile: archive.profile,
                    icon: profile_icon,
                    repositories,
                    units,
                    links,
                    dashboards,
                    identifiers: refs.ids,
                },
            )
            .await
            .map_err(|error| {
                transfer_failure(error, "Could not save the imported data. Try again")
            })?;
        self.notifier.reload().await;
        Ok(())
    }
}

impl RestorePlan {
    pub fn resolve_dashboard_links(boards: &mut [Dashboard], ids: &HashMap<Uuid, Uuid>) {
        for tile in boards.iter_mut().flat_map(|board| &mut board.tiles) {
            if let Some(link) = &mut tile.link
                && (link.url.starts_with('/') || link.url.starts_with("#tile="))
            {
                let old = link.url.clone();
                for segment in old.split(['/', '=', '?', '&', '#']) {
                    if let Ok(uuid) = Uuid::parse_str(segment)
                        && let Some(new) = ids.get(&uuid)
                    {
                        link.url = link.url.replace(segment, &new.to_string());
                    }
                }
            }
        }
    }
}
