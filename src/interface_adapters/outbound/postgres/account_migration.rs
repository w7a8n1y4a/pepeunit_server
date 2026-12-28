use std::collections::{HashMap, HashSet};

use super::{
    PostgresStore,
    dashboards::{read_dashboard, stage_dashboard},
    icons::stage_icon,
};
use crate::entities::{
    account_migration::*, devices::topics::Direction, repositories::GitPlatform,
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    account_migration::{
        ExistingRepo, ExportSnapshot, MigrationStore, RestoreLimits, RestorePlan, RestoreRepo,
        RestoreUnit, dashboard_issue, invalid, repository_issue, repository_name, too_large,
        unit_issue,
    },
    errors::{ApplicationError, Fault},
};
use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::Utc;
use futures_util::TryStreamExt;
use sqlx::{PgConnection, Postgres, Transaction, types::Json};
use uuid::Uuid;

#[derive(sqlx::FromRow)]
struct UserRow {
    login: Option<String>,
    language: Option<String>,
    time_zone: Option<i16>,
    image_bin: Vec<u8>,
    scheduled: bool,
    schedule: String,
    data_pipe_alert: bool,
    telegram_alert: bool,
}
#[derive(sqlx::FromRow)]
struct DeviceRow {
    uuid: Uuid,
    name: String,
    repo_uuid: Uuid,
    image_bin: Vec<u8>,
    target_branch: String,
    is_auto_update_unit: bool,
    target_firmware_asset: Option<String>,
    selected_tag: Option<Uuid>,
    current_repository_tag_uuid: Option<Uuid>,
    unit_state_dict: Option<String>,
    cipher_env_dict: Option<String>,
    cipher_state_storage: Option<String>,
}
#[derive(sqlx::FromRow)]
struct PinRow {
    uuid: Uuid,
    direction: String,
    topic_name: String,
    is_rewritable_input: bool,
    state: Option<String>,
    signals: Json<Vec<ArchiveSignal>>,
}

async fn read_io(
    db: &mut PgConnection,
    unit: Uuid,
    creator: Uuid,
    budget: &mut usize,
) -> Result<Vec<ArchiveIo>, ApplicationError> {
    let mut rows=sqlx::query_as::<_,PinRow>(
        "SELECT io.uuid,io.type AS direction,io.topic_name,io.is_rewritable_input,io.state,
         COALESCE((SELECT jsonb_agg(jsonb_build_object('name',s.name,'payload',s.payload) ORDER BY s.uuid)
                   FROM unit_input_signals s WHERE s.input_uuid=io.uuid AND s.user_uuid=$2),'[]'::jsonb) AS signals
         FROM units_io io WHERE io.unit_uuid=$1 AND io.creator_uuid=$2 ORDER BY io.uuid")
        .bind(unit).bind(creator).fetch(&mut *db);
    let mut result = Vec::new();
    while let Some(row) = rows.try_next().await.context("Read UnitIO snapshot")? {
        let io = ArchiveIo {
            uuid: row.uuid,
            direction: Direction::from_wire(&row.direction).context("Unknown UnitIO direction")?,
            topic: row.topic_name,
            rewritable: row.is_rewritable_input,
            value: row.state,
            signals: row.signals.0,
        };
        reserve(
            budget,
            serde_json::to_vec(&io)
                .context("Measure UnitIO data")?
                .len(),
        )?;
        result.push(io);
    }
    Ok(result)
}

fn reserve(budget: &mut usize, amount: usize) -> Result<(), Fault> {
    *budget = budget.checked_sub(amount).ok_or_else(too_large)?;
    Ok(())
}

async fn snapshot(
    db: &mut PgConnection,
    creator: Uuid,
) -> Result<ExportSnapshot, ApplicationError> {
    let mut budget = AccountArchive::MAX_BYTES;
    let user=sqlx::query_as::<_,UserRow>(
        "SELECT u.login,u.language,u.time_zone,i.image_bin,n.is_scheduled_alert_enable AS scheduled,
            n.scheduled_notification_time AS schedule,n.is_data_pipe_alert_enable AS data_pipe_alert,
            n.is_telegram_alert_enable AS telegram_alert
         FROM users u JOIN icons i ON u.icon_uuid=i.uuid JOIN notification_settings n ON n.user_uuid=u.uuid
         WHERE u.uuid=$1 AND u.status='Active'")
        .bind(creator).fetch_optional(&mut *db).await.context("Read account profile")?
        .ok_or_else(|| Fault::invalid(ErrorCode::AccountArchiveUnavailable, "The active profile, image or notification settings are missing"))?;
    let profile = Profile {
        login: user.login,
        language: user.language,
        time_zone: user.time_zone,
        icon: STANDARD.encode(user.image_bin),
        scheduled: user.scheduled,
        schedule: user.schedule,
        data_pipe_alert: user.data_pipe_alert,
        telegram_alert: user.telegram_alert,
    };
    reserve(&mut budget, profile.icon.len())?;
    let mut units = Vec::new();
    let mut tags_by_repo = HashMap::<Uuid, HashSet<Uuid>>::new();
    {
        let mut rows = sqlx::query_as::<_, DeviceRow>(concat!(
            "SELECT unit.uuid,unit.name,unit.repo_uuid,icon.image_bin,unit.target_branch,
            unit.is_auto_update_unit,unit.target_firmware_asset,unit.current_repository_tag_uuid,
            unit.unit_state_dict,unit.cipher_env_dict,unit.cipher_state_storage,",
            selected_unit_tag_uuid!(),
            " AS selected_tag FROM units unit JOIN icons icon ON icon.uuid=unit.icon_uuid
         WHERE unit.creator_uuid=$1 ORDER BY unit.uuid"
        ))
        .bind(creator)
        .fetch(&mut *db);
        while let Some(row) = rows.try_next().await.context("Read account Units")? {
            let tag = row
                .selected_tag
                .ok_or_else(|| unit_issue(&row.name, row.uuid, "A Unit has no selected Git tag"))?;
            let versions = tags_by_repo.entry(row.repo_uuid).or_default();
            versions.insert(tag);
            versions.extend(row.current_repository_tag_uuid);
            let unit = ArchiveUnit {
                uuid: row.uuid,
                name: row.name,
                repo: row.repo_uuid,
                icon: STANDARD.encode(row.image_bin),
                branch: row.target_branch,
                automatic: row.is_auto_update_unit,
                asset: row.target_firmware_asset,
                selected_tag: tag,
                current_tag: row.current_repository_tag_uuid,
                state: row.unit_state_dict,
                environment: row.cipher_env_dict,
                storage: row.cipher_state_storage,
                unit_ios: vec![],
            };
            reserve(
                &mut budget,
                unit.icon.len()
                    + unit.state.as_ref().map_or(0, String::len)
                    + unit.environment.as_ref().map_or(0, String::len) / 2
                    + unit.storage.as_ref().map_or(0, String::len) / 2
                    + 128,
            )?;
            units.push(unit);
        }
    }
    for unit in &mut units {
        unit.unit_ios = read_io(db, unit.uuid, creator, &mut budget).await?;
    }
    let mut repositories = Vec::new();
    let mut encrypted_credentials = HashMap::new();
    for (uuid, versions) in tags_by_repo {
        let (platform,url,public,cipher):(String,String,bool,Option<String>)=sqlx::query_as(
            "SELECT platform,repository_url,is_public_repository,cipher_credentials_private_repository FROM repo WHERE uuid=$1")
            .bind(uuid).fetch_one(&mut *db).await.context("Read source repository")?;
        if let Some(cipher) = cipher {
            encrypted_credentials.insert(uuid, cipher);
        }
        let mut tags = Vec::new();
        let wanted = versions.into_iter().collect::<Vec<_>>();
        let mut rows = sqlx::query_as::<_, (Uuid, String)>(
            "SELECT uuid, tag_name
             FROM repository_tags WHERE repo_uuid=$1 AND uuid=ANY($2) ORDER BY tag_name",
        )
        .bind(uuid)
        .bind(&wanted)
        .fetch(&mut *db);
        while let Some((uuid, name)) = rows.try_next().await.context("Read repository tags")? {
            let entry = ArchiveTag { uuid, name };
            reserve(
                &mut budget,
                serde_json::to_vec(&entry)
                    .context("Measure tag data")?
                    .len(),
            )?;
            tags.push(entry);
        }
        if tags.len() != wanted.len() {
            return Err(Fault::invalid(
                ErrorCode::AccountArchiveInvalid,
                repository_issue(
                    &format!("Repository {uuid}"),
                    None,
                    None,
                    "Missing Unit tag",
                ),
            )
            .into());
        }
        repositories.push(ArchiveRepo {
            uuid,
            platform: GitPlatform::from_wire(&platform).context("Invalid Git platform")?,
            url,
            public,
            credentials: None,
            tags,
        });
    }
    let mut links = Vec::new();
    {
        let mut rows=sqlx::query_as::<_,(Uuid,Uuid)>(
            "SELECT l.output_uuid,l.input_uuid FROM links l
              JOIN units_io o ON o.uuid=l.output_uuid JOIN units uo ON uo.uuid=o.unit_uuid
              JOIN units_io i ON i.uuid=l.input_uuid JOIN units ui ON ui.uuid=i.unit_uuid
              WHERE (l.status IS NULL OR l.status='Active')
                AND uo.creator_uuid=$1 AND ui.creator_uuid=$1 AND i.creator_uuid=$1 AND o.creator_uuid=$1 ORDER BY l.uuid")
            .bind(creator).fetch(&mut *db);
        while let Some((output, input)) = rows.try_next().await.context("Read internal links")? {
            reserve(&mut budget, 72)?;
            links.push(ArchiveLink { output, input });
        }
    }
    let mut dashboards = Vec::new();
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT uuid FROM dashboards WHERE creator_uuid=$1 ORDER BY uuid LIMIT $2",
    )
    .bind(creator)
    .bind(i64::try_from(budget / 36 + 1).context("Account size")?)
    .fetch_all(&mut *db)
    .await
    .context("List dashboards")?;
    for id in ids {
        let d = read_dashboard(db, id).await?.context("Missing dashboard")?;
        let board = ArchiveBoard {
            uuid: d.uuid,
            name: d.name,
            time_range_seconds: d.time_range_seconds,
            refresh_seconds: d.refresh_seconds,
            tiles: d.tiles,
        };
        reserve(
            &mut budget,
            serde_json::to_vec(&board)
                .context("Measure dashboard")?
                .len(),
        )?;
        dashboards.push(board);
    }
    Ok(ExportSnapshot {
        archive: AccountArchive {
            format_version: AccountArchive::VERSION,
            profile,
            repositories,
            units,
            links,
            dashboards,
        },
        encrypted_credentials,
    })
}

impl MigrationStore for PostgresStore {
    async fn snapshot_account(&self, creator: Uuid) -> Result<ExportSnapshot, ApplicationError> {
        let mut tx = self.read_snapshot().await?;
        let result = snapshot(&mut tx, creator).await?;
        tx.commit().await.context("Finish export snapshot")?;
        Ok(result)
    }

    async fn restore_limits(&self) -> Result<RestoreLimits> {
        let (state, secret, sources): (i32, i32, i32) = sqlx::query_as(
            "SELECT pu_instance_max_state_size,pu_instance_cipher_max_length,
            pu_datapipe_limit_unit_io_per_one_panel FROM instance_settings WHERE uuid=$1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await?;
        Ok(RestoreLimits {
            state: state.try_into()?,
            secret: secret.try_into()?,
            sources: sources.try_into()?,
        })
    }

    async fn existing_repo(&self, url: &str) -> Result<Option<ExistingRepo>> {
        let row:Option<(Uuid,Option<String>,bool,String,bool)>=sqlx::query_as(
            "SELECT uuid,cipher_credentials_private_repository,is_public_repository,platform,is_creation_blocked FROM repo WHERE repository_url=$1")
            .bind(url).fetch_optional(&self.pool).await?;
        Ok(row.map(
            |(uuid, encrypted_credentials, public, platform, blocked)| ExistingRepo {
                uuid,
                encrypted_credentials,
                public,
                platform,
                blocked,
            },
        ))
    }

    async fn restore_account(
        &self,
        creator: Uuid,
        task: Uuid,
        plan: RestorePlan,
    ) -> Result<(), ApplicationError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .context("Start account restoration")?;
        let now = Utc::now().naive_utc();
        let allowed:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM operation_tasks WHERE uuid=$1 AND creator_uuid=$2 AND task_type='ImportAccount' AND status='Running' FOR UPDATE)")
            .bind(task).bind(creator).fetch_one(&mut *tx).await.context("Check import owner")?;
        if !allowed {
            return Err(invalid("Invalid import task").into());
        }
        let profile = plan.profile;
        let icon = stage_icon(&mut tx, plan.icon, now).await?;
        let previous: Uuid = sqlx::query_scalar(
            "UPDATE users SET login = COALESCE($2, login), icon_uuid = $3,
                language = COALESCE($4, language), time_zone = COALESCE($5, time_zone)
             WHERE uuid = $1 AND status = 'Active' RETURNING OLD.icon_uuid",
        )
        .bind(creator)
        .bind(profile.login)
        .bind(icon.uuid)
        .bind(profile.language)
        .bind(profile.time_zone)
        .fetch_optional(&mut *tx)
        .await
        .context("Restore profile")?
        .ok_or_else(|| invalid("The destination account is no longer active"))?;
        sqlx::query("DELETE FROM icons WHERE uuid=$1 AND NOT EXISTS(SELECT 1 FROM users WHERE icon_uuid=$1)
           AND NOT EXISTS(SELECT 1 FROM units WHERE icon_uuid=$1) AND NOT EXISTS(SELECT 1 FROM repo WHERE icon_uuid=$1)
           AND NOT EXISTS(SELECT 1 FROM instance_settings WHERE icon_uuid=$1)")
            .bind(previous).execute(&mut *tx).await.context("Remove old profile image")?;
        sqlx::query("INSERT INTO notification_settings(uuid,user_uuid,is_scheduled_alert_enable,scheduled_notification_time,is_data_pipe_alert_enable,is_telegram_alert_enable)
           VALUES(gen_random_uuid(),$1,$2,$3,$4,$5) ON CONFLICT(user_uuid) DO UPDATE SET is_scheduled_alert_enable=$2, scheduled_notification_time=$3,
           is_data_pipe_alert_enable=$4,is_telegram_alert_enable=$5")
            .bind(creator).bind(profile.scheduled).bind(profile.schedule).bind(profile.data_pipe_alert).bind(profile.telegram_alert)
            .execute(&mut *tx).await.context("Restore notification settings")?;
        let updated = plan
            .repositories
            .iter()
            .filter(|repo| repo.previous.is_some())
            .count();
        let added = plan.repositories.len() - updated;
        let mut ids = plan.identifiers;
        for repo in plan.repositories {
            stage_repo(&mut tx, creator, repo, &mut ids).await?;
        }
        let units = plan.units.len();
        let ios: usize = plan.units.iter().map(|u| u.data.unit_ios.len()).sum();
        for unit in plan.units {
            stage_unit(&mut tx, creator, unit, &ids).await?;
        }
        for link in &plan.links {
            sqlx::query("INSERT INTO links(uuid,output_uuid,input_uuid,creator_uuid) VALUES(gen_random_uuid(),$1,$2,$3)")
                .bind(link.output).bind(link.input).bind(creator).execute(&mut *tx).await.context("Restore internal link")?;
        }
        let mut dashboards = plan.dashboards;
        RestorePlan::resolve_dashboard_links(&mut dashboards, &ids);
        for dashboard in &dashboards {
            stage_dashboard(&mut tx, dashboard).await.map_err(|error| {
                if matches!(&error, ApplicationError::Fault(fault) if fault.code == ErrorCode::DashboardNameNotUnique) {
                    dashboard_issue(&dashboard.name, dashboard.uuid, "A dashboard with this name already exists. Rename it in the destination account and retry").into()
                } else {
                    error
                }
            })?;
        }
        let summary=serde_json::json!({"repos_added":added,"repos_updated":updated,"units":units,"unit_ios":ios,"dashboards":dashboards.len(),"links":plan.links.len()}).to_string();
        let success =
            Self::stage_operation_finish(&mut tx, task, Ok(summary), Utc::now().naive_utc())
                .await?;
        if !success {
            return Err(invalid("Import task was cancelled").into());
        }
        tx.commit()
            .await
            .context("Commit account and completion report")?;
        Ok(())
    }
}

async fn stage_repo(
    tx: &mut Transaction<'_, Postgres>,
    creator: Uuid,
    repo: RestoreRepo,
    ids: &mut HashMap<Uuid, Uuid>,
) -> Result<(), ApplicationError> {
    let data = repo.data;
    let conflict = |tag: Option<&str>, reason| {
        Fault::invalid(
            ErrorCode::AccountArchiveInvalid,
            repository_issue(&repository_name(&data), tag, None, reason),
        )
    };
    let now = Utc::now().naive_utc();
    let repo_id = if let Some(previous) = repo.previous {
        sqlx::query_scalar::<_,Uuid>(
            "UPDATE repo SET cipher_credentials_private_repository=$2,
                branches=ARRAY(SELECT DISTINCT unnest(branches || $6::text[])),last_update_datetime=$7,
                is_have_front_unit_yml=true,front_unit_yml_search=COALESCE(front_unit_yml_search,$8),
                latest_release=COALESCE(latest_release,$9)
             WHERE uuid=$1 AND repository_url=$3 AND platform=$4 AND is_public_repository=$5 AND NOT is_creation_blocked
                AND cipher_credentials_private_repository IS NOT DISTINCT FROM $10 AND sync_status IS DISTINCT FROM 'Processing'
             RETURNING uuid")
            .bind(previous.uuid).bind(repo.encrypted_credentials).bind(&data.url).bind(data.platform.as_wire()).bind(data.public)
            .bind(repo.branches).bind(now).bind(repo.search.map(Json)).bind(repo.latest_release.map(Json)).bind(previous.encrypted_credentials)
            .fetch_optional(&mut **tx).await.context("Restore existing repository")?
            .ok_or_else(|| conflict(None, "Repository changed or is syncing. Retry the import"))?
    } else {
        let icon = stage_icon(tx, repo.icon, now).await?;
        sqlx::query_scalar(
            "INSERT INTO repo(uuid,icon_uuid,repository_url,platform,is_public_repository,cipher_credentials_private_repository,creator_uuid,
              branches,create_datetime,last_update_datetime,sync_status,sync_last_datetime,is_have_front_unit_yml,front_unit_yml_search,latest_release)
             VALUES(gen_random_uuid(),$1,$2,$3,$4,$5,$6,$7,$8,$8,'Updated',$8,true,$9,$10)
             ON CONFLICT(repository_url) DO NOTHING RETURNING uuid")
            .bind(icon.uuid).bind(&data.url).bind(data.platform.as_wire()).bind(data.public).bind(repo.encrypted_credentials)
            .bind(creator).bind(repo.branches).bind(now).bind(repo.search.map(Json)).bind(repo.latest_release.map(Json))
            .fetch_optional(&mut **tx).await.context("Restore repository")?
            .ok_or_else(|| conflict(None, "Repository changed or is syncing. Retry the import"))?
    };
    ids.insert(data.uuid, repo_id);
    for version in repo.tags {
        let tag = version.tag;
        let uuid:Uuid=sqlx::query_scalar(
            "INSERT INTO repository_tags(uuid,repo_uuid,tag_name,available_branches,unit_yml_file,release_publish_datetime,assets)
             VALUES(gen_random_uuid(),$1,$2,$3,$4,$5,$6)
             ON CONFLICT(repo_uuid,tag_name) DO UPDATE SET available_branches=excluded.available_branches,
                release_publish_datetime=excluded.release_publish_datetime,assets=excluded.assets
             WHERE repository_tags.unit_yml_file=excluded.unit_yml_file RETURNING uuid")
            .bind(repo_id).bind(&tag.tag_name).bind(version.branches.as_ref()).bind(version.manifest.as_slice())
            .bind(tag.release_publish_datetime).bind(tag.assets.map(Json))
            .fetch_optional(&mut **tx).await.context("Restore repository tag")?
            .ok_or_else(|| conflict(Some(&tag.tag_name), "unit.yml differs from the tag stored on this instance"))?;
        ids.insert(version.uuid, uuid);
    }
    Ok(())
}

async fn stage_unit(
    tx: &mut Transaction<'_, Postgres>,
    creator: Uuid,
    unit: RestoreUnit,
    ids: &HashMap<Uuid, Uuid>,
) -> Result<(), ApplicationError> {
    let now = Utc::now().naive_utc();
    let u = unit.data;
    let icon = stage_icon(tx, unit.icon, now).await?;
    let selected = *ids.get(&u.selected_tag).context("Unknown target tag")?;
    let current = u
        .current_tag
        .map(|old| ids.get(&old).copied().context("Unknown current tag"))
        .transpose()?;
    let inserted = sqlx::query(
        "INSERT INTO units(uuid,icon_uuid,name,repo_uuid,creator_uuid,visibility_level,create_datetime,last_update_datetime,
            is_auto_update_unit,target_branch,target_firmware_asset,target_repository_tag_uuid,current_repository_tag_uuid,
            unit_state_dict,cipher_env_dict,cipher_state_storage)
         VALUES($1,$2,$3,$4,$5,'Private',$6,$6,$7,$8,$9,$10,$11,$12,$13,$14)
         ON CONFLICT ON CONSTRAINT units_creator_name_key DO NOTHING")
        .bind(u.uuid).bind(icon.uuid).bind(&u.name).bind(*ids.get(&u.repo).context("Unknown repository")?).bind(creator)
        .bind(now).bind(u.automatic).bind(u.branch).bind(u.asset).bind((!u.automatic).then_some(selected)).bind(current)
        .bind(u.state).bind(u.environment).bind(u.storage).execute(&mut **tx).await.context("Restore Unit")?;
    if inserted.rows_affected() == 0 {
        return Err(unit_issue(
            &u.name,
            u.uuid,
            "A Unit with this name already exists. Rename it in the destination account and retry",
        )
        .into());
    }
    let actual: Option<Uuid> = sqlx::query_scalar(concat!(
        "SELECT ",
        selected_unit_tag_uuid!(),
        " FROM units unit WHERE unit.uuid=$1"
    ))
    .bind(u.uuid)
    .fetch_one(&mut **tx)
    .await
    .context("Check selected Unit tag")?;
    if actual != Some(selected) {
        return Err(unit_issue(&u.name, u.uuid, "A newer release changed the selected version. Select the tag manually and export again").into());
    }
    for io in u.unit_ios {
        sqlx::query("INSERT INTO units_io(uuid,type,visibility_level,is_rewritable_input,topic_name,create_datetime,last_update_datetime,state,creator_uuid,unit_uuid)
             VALUES($1,$2,'Private',$3,$4,$5,$5,$6,$7,$8)")
            .bind(io.uuid).bind(io.direction.as_wire()).bind(io.rewritable).bind(io.topic).bind(now).bind(io.value)
            .bind(creator).bind(u.uuid).execute(&mut **tx).await.context("Restore UnitIO")?;
        for signal in io.signals {
            sqlx::query("INSERT INTO unit_input_signals(uuid,input_uuid,user_uuid,name,payload) VALUES(gen_random_uuid(),$1,$2,$3,$4)")
                .bind(io.uuid).bind(creator).bind(signal.name).bind(signal.payload).execute(&mut **tx).await.context("Restore input signal")?;
        }
    }
    Ok(())
}
