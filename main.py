import os
import sys
import logging
import json
import datetime
from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURATION LOGGING (DOIT ÊTRE FAIT EN PREMIER POUR LE TRACE CLIENT) ---
log_format = os.getenv("LOG_FORMAT", "JSON").upper()
log_level_name = os.getenv("LOG_LEVEL", "INFO").upper()
log_level = getattr(logging, log_level_name, logging.INFO)

if log_format == "JSON":
    try:
        from google.cloud.logging.handlers import StructuredLogHandler

        project_id = os.getenv("GOOGLE_CLOUD_PROJECT")
        handler = StructuredLogHandler(project=project_id)
        logging.getLogger().addHandler(handler)
    except ImportError:
        logging.basicConfig(level=log_level)
    os.environ["RUNTIME__LOG_FORMAT"] = "JSON"
else:
    # Format texte standard pour environnement local
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        stream=sys.stdout,
    )
    os.environ["RUNTIME__LOG_FORMAT"] = "TEXT"

logging.getLogger().setLevel(log_level)
os.environ["RUNTIME__LOG_LEVEL"] = log_level_name
logging.captureWarnings(True)

# --- MONKEY PATCH ORACLEDB (EMPECHE LES CRASH SUR DATES INVALIDES) ---
import oracledb

oracledb.defaults.arraysize = 10000  # au lieu de 100
oracledb.defaults.prefetchrows = 10000  # prefetch côté driver pour accélérer les gros chargements (surtout avec dlt qui traite par lots)
oracledb.defaults.fetch_lobs = (
    False  # CLOB → str, BLOB → bytes au fetch (sinon pyarrow crash sur les objets LOB)
)


def date_out_converter(val):
    """Convertisseur pour les dates Oracle hors intervalle Python (ex: année -5579)"""
    if val is None:
        return None
    try:
        # On vérifie l'année (4 premiers caractères) avant conversion
        year_str = val[:4]
        # Si l'année est négative ou hors intervalle [0001-9999]
        if year_str.startswith("-") or int(year_str) < 1 or int(year_str) > 9999:
            logging.error(
                f"!!! CRITICAL PATCH !!! Date Oracle invalide neutralisée : {val}"
            )
            return None
        # On retourne un objet datetime ISO-compatible
        return datetime.datetime.fromisoformat(val.replace(" ", "T"))
    except Exception:
        return None


def oracle_output_type_handler(cursor, metadata):
    """Handler global pour intercepter les types temporels et les traiter via date_out_converter"""
    if metadata.type in (
        oracledb.DB_TYPE_DATE,
        oracledb.DB_TYPE_TIMESTAMP,
        oracledb.DB_TYPE_TIMESTAMP_TZ,
        oracledb.DB_TYPE_TIMESTAMP_LTZ,
    ):
        return cursor.var(
            oracledb.DB_TYPE_VARCHAR,
            arraysize=cursor.arraysize,
            outconverter=date_out_converter,
        )


def _apply_patch(conn):
    """Applique le handler sur une nouvelle connexion"""
    if hasattr(conn, "outputtypehandler"):
        conn.outputtypehandler = oracle_output_type_handler
    return conn


# Patche les points d'entrée de connexion pour garantir l'activation du handler
_original_connect = oracledb.connect


def _patched_connect(*args, **kwargs):
    return _apply_patch(_original_connect(*args, **kwargs))


oracledb.connect = _patched_connect

if hasattr(oracledb, "Connection"):
    _original_Connection = oracledb.Connection

    def _patched_Connection(*args, **kwargs):
        return _apply_patch(_original_Connection(*args, **kwargs))

    oracledb.Connection = _patched_Connection

if hasattr(oracledb, "Connect"):
    oracledb.Connect = _patched_connect

# --- IMPORTS DLT & SQLALCHEMY ---
import dlt
from dlt.sources.sql_database import sql_database
from dlt.destinations.adapters import bigquery_adapter
from dlt.destinations.exceptions import DatabaseUndefinedRelation
from dlt.destinations.impl.bigquery import sql_client as bq_sql_client
from sqlalchemy import event, create_engine, Column, literal_column, cast, func
from sqlalchemy.dialects import mysql, postgresql
from sqlalchemy.engine import Engine
from sqlalchemy.sql import sqltypes
from google.cloud import secretmanager

# --- PATCH 1 : BIGQUERY TRUNCATE — ignore les tables utilisateur inexistantes ---
# DLT utilise `truncate-and-insert` par défaut pour write_disposition="replace".
# Il tente un TRUNCATE avant d'insérer. Si la table a été supprimée manuellement,
# le TRUNCATE échoue avec DatabaseUndefinedRelation. Ce patch l'intercepte table
# par table et continue silencieusement : DLT créera la table lors du chargement.
_original_truncate_tables = bq_sql_client.BigQuerySqlClient.truncate_tables


def _safe_truncate_tables(self, *tables: str) -> None:
    for table in tables:
        try:
            _original_truncate_tables(self, table)
        except DatabaseUndefinedRelation:
            logging.warning(
                f"Table '{table}' introuvable lors du TRUNCATE (mode replace) — "
                "elle sera créée lors du chargement des données."
            )


bq_sql_client.BigQuerySqlClient.truncate_tables = _safe_truncate_tables
logging.info("Patch 1 actif : truncate_tables tolère les tables supprimées.")


# NOTE : pour réinitialiser complètement DLT (ex: changement de colonnes), supprimer
# le DATASET ENTIER `lisa` dans BigQuery. DLT le recrée avec toutes ses tables internes.
# Ne JAMAIS supprimer uniquement les tables `_dlt_pipeline_state` ou `_dlt_loads`
# sans supprimer le dataset entier — DLT crasherait car il ne les recrée pas.


# Paramètre de normalisation (requis pour éviter les erreurs de fork avec certains pilotes)
os.environ["NORMALIZE__START_METHOD"] = os.getenv("NORMALIZE_START_METHOD", "spawn")

# Force dlt à tolérer les schémas partiels (ex: quand on utilise une requête personnalisée qui
# omet des colonnes reflétées par erreur). Au lieu de crasher sur "ArrowInvalid", dlt
# promouvra les types et remplira les colonnes manquantes avec des NULL.
os.environ["SOURCES__SQL_DATABASE__ARROW_CONCAT_PROMOTE_OPTIONS"] = "full"
logging.info("Promotion de schéma Arrow configurée sur 'full'.")

# Extraction table par table. Le défaut dlt (round_robin) avance tous les générateurs de
# tables à tour de rôle dans un seul thread : chaque table garde sa connexion et son curseur
# ouverts jusqu'à sa fin, soit ~1 connexion par table, pour un débit identique (une seule
# lecture active à la fois). Mesuré sur aviva/iceo (Oracle) et spnc/scott2 (PG) :
# 1 connexion au lieu de ~1 par table, et des runs 30 à 45 % plus courts.
# Surchargeable par EXTRACT__NEXT_ITEM_MODE=round_robin.
os.environ.setdefault("EXTRACT__NEXT_ITEM_MODE", "fifo")

# Mode Thick Oracle (requis pour les versions < 12.1 ou les types complexes)
if os.getenv("ENABLE_ORACLE_THICK_MODE", "").lower() == "true":
    lib_dir = os.getenv("ORACLE_IC_PATH")
    try:
        oracledb.init_oracle_client(lib_dir=lib_dir)
        logging.info("Mode Oracle Thick activé (utilisation de l'Instant Client)")
    except Exception as e:
        logging.error(f"Erreur lors de l'activation du mode Oracle Thick: {e}")
        sys.exit(1)


# Événements SQLAlchemy pour renforcer le réglage de session et le handler
# Ces handlers sont limités aux connexions oracledb pour ne pas perturber PostgreSQL.
@event.listens_for(Engine, "connect")
def set_oracle_params(dbapi_connection, connection_record):
    """Configuration de la session Oracle — ignoré si ce n'est pas une connexion oracledb."""
    # On vérifie que c'est bien une connexion oracledb avant toute chose
    # outputtypehandler est un attribut exclusif aux connexions oracledb
    # (absent de psycopg2/PostgreSQL) — c'est le moyen de détecter le type
    if not hasattr(dbapi_connection, "outputtypehandler"):
        return
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'")
        cursor.execute(
            "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6'"
        )
    except Exception:
        pass
    finally:
        cursor.close()
    _apply_patch(dbapi_connection)


@event.listens_for(Engine, "before_cursor_execute")
def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
    """Force l'installation du handler Oracle sur le curseur — ignoré si ce n'est pas oracledb."""
    if hasattr(cursor, "outputtypehandler") and hasattr(
        getattr(cursor, "connection", None), "outputtypehandler"
    ):
        cursor.outputtypehandler = oracle_output_type_handler


def mysql_conversions():
    """Convertisseurs pymysql : dates invalides (0000-00-00, 30 février...) -> NULL.

    pymysql renvoie la chaîne brute quand il ne sait pas parser une date, ce qui fait
    planter la conversion Arrow d'une colonne typée timestamp/date.
    """
    from pymysql.constants import FIELD_TYPE
    from pymysql.converters import conversions

    def _none_if_str(convert):
        def wrapper(value):
            result = convert(value)
            return None if isinstance(result, str) else result
        return wrapper

    conv = conversions.copy()
    for field_type in (FIELD_TYPE.DATE, FIELD_TYPE.DATETIME, FIELD_TYPE.TIMESTAMP):
        conv[field_type] = _none_if_str(conv[field_type])
    return conv


def run_pipeline():
    # Configuration BDD
    secret_url = os.environ.get("DB_URL_SECRET")

    client = secretmanager.SecretManagerServiceClient()
    response = client.access_secret_version(request={"name": secret_url})
    db_url = response.payload.data.decode("UTF-8").strip()

    # MySQL : "mysql://" pointe par défaut sur mysqlclient (non installé) -> forcer pymysql
    if db_url.startswith("mysql://"):
        db_url = "mysql+pymysql://" + db_url[len("mysql://"):]

    # Injection automatique de disable_oob=true pour le mode Oracle Thin
    # Cela évite les lenteurs/blocages liés au "Out of Band" breaks, fréquents dans Docker/K8s
    if (
        "oracle" in db_url
        and "disable_oob=true" not in db_url
        and os.getenv("ENABLE_ORACLE_THICK_MODE", "").lower() != "true"
    ):
        separator = "&" if "?" in db_url else "?"
        db_url = f"{db_url}{separator}disable_oob=true"
        logging.info(
            "Paramètre disable_oob=true ajouté à la chaîne de connexion (Mode Thin)."
        )

    # Configuration des variables d'environnement
    db_schema = os.getenv("DB_SCHEMA", "").strip() or None
    bq_dataset_id = os.getenv("BQ_DATASET_ID", "").strip()
    bq_project_id = os.getenv("GOOGLE_CLOUD_PROJECT", "").strip()

    # Inclusion/Exclusion/Préfixe de tables
    tables_include = os.getenv("TABLES_INCLUDE") or os.getenv("TABLE_INCLUDE")
    tables_exclude = os.getenv("TABLES_EXCLUDE") or os.getenv("TABLE_EXCLUDE")
    tables_prefix = os.getenv("TABLES_PREFIX") or os.getenv("TABLE_PREFIX")

    # Nouvelles configurations pour l'incrémental et le mode hybride
    global_incremental_col = os.getenv("INCREMENTAL_COLUMN")
    global_primary_key = os.getenv("PRIMARY_KEY")
    global_write_disposition = os.getenv("WRITE_DISPOSITION", "replace")
    global_cursor_missing = os.getenv("ON_CURSOR_VALUE_MISSING", "include")
    # Fenêtre de rattrapage du curseur incrémental, en JOURS (défaut : aucune).
    # Surchargeable par table via `incremental_lag_days` dans TABLE_CONFIGS.
    global_incremental_lag_days = os.getenv("INCREMENTAL_LAG_DAYS")

    # Exclusions globales appliquées à toutes les tables
    global_exclude_raw = os.getenv("GLOBAL_EXCLUDE", "").strip()
    global_exclude_list = (
        [t.strip() for t in global_exclude_raw.split(",")] if global_exclude_raw else []
    )

    # Configuration spécifique par table (JSON)
    table_configs_raw = os.getenv("TABLE_CONFIGS", "{}")
    try:
        # On normalise les clés en minuscules pour une recherche insensible à la casse
        raw_configs = json.loads(table_configs_raw)
        table_configs = {k.lower(): v for k, v in raw_configs.items()}
    except json.JSONDecodeError as e:
        logging.error(f"Erreur lors du parsing de TABLE_CONFIGS: {e}")
        table_configs = {}

    # --- CURSOR CALCULÉ (incremental_coalesce) ---
    # Map table (clé minuscule) -> liste de colonnes source pour coalesce(col1, col2, ...).
    # Sert de cursor "dernière touche" quand la date de modif n'est renseignée qu'en cas
    # d'update (NULL sinon) : coalesce(date_maj, date_creation). Optionnel ; si une table
    # n'y figure pas, son comportement est strictement inchangé.
    coalesce_cursors = {
        tname: cfg["incremental_coalesce"]
        for tname, cfg in table_configs.items()
        if isinstance(cfg, dict) and cfg.get("incremental_coalesce")
    }

    # --- LOTS INCRÉMENTAUX (incremental_batch_rows) ---
    # Map table (clé minuscule) -> nombre max de lignes par run. Ajoute ORDER BY curseur
    # + LIMIT à la requête : le premier chargement d'une grosse table se fait en plusieurs
    # runs, chacun sous les limites de durée de requête du serveur source.
    batch_rows = {
        tname: int(cfg["incremental_batch_rows"])
        for tname, cfg in table_configs.items()
        if isinstance(cfg, dict) and cfg.get("incremental_batch_rows")
    }

    if not secret_url or not bq_dataset_id:
        logging.error("DB_URL_SECRET et BQ_DATASET_ID sont requis.")
        sys.exit(1)

    logging.info(f"Démarrage de la pipeline vers BigQuery (Dataset: {bq_dataset_id})")

    # Configuration de la destination
    destination_params = {"location": os.getenv("BQ_LOCATION", "EU")}
    if bq_project_id:
        destination_params["project_id"] = bq_project_id

    loader_format = os.getenv("LOADER_FILE_FORMAT", "parquet")

    # Staging GCS optionnel : accélère le chargement si un bucket est configuré
    bucket_url = os.getenv("BUCKET_URL")
    staging = "filesystem" if bucket_url else None
    if bucket_url:
        logging.info(f"Staging GCS activé : {bucket_url} (Format: {loader_format})")

    # Nom du pipeline : auto-généré à partir du dataset pour isolation, ou via variable d'environnement
    default_pipeline_name = (
        f"db_to_bq_{bq_dataset_id}" if bq_dataset_id else "db_to_bq_generic"
    )
    pipeline_id = os.getenv("PIPELINE_NAME", default_pipeline_name)

    try:
        logging.info("--- DÉMARRAGE DE LA PIPELINE (Debug Mode) ---")
        pipeline = dlt.pipeline(
            pipeline_name=pipeline_id,
            destination=dlt.destinations.bigquery(**destination_params),
            dataset_name=bq_dataset_id,
            staging=staging,
            progress="log",
        )

        # Création de l'engine SQLAlchemy pour l'inspection et dlt.
        # Pool volontairement petit et sans débordement : en extraction fifo, une seule
        # table est lue à la fois (+ réflexion / commentaires / requête de borne des lots).
        # Il sert de plafond dur : les instances Oracle et PG sont partagées par tous les jobs.
        # Ne l'augmenter que si EXTRACT__NEXT_ITEM_MODE=round_robin (≈ 1 connexion par table).
        pool_size = int(os.getenv("DB_POOL_SIZE", "5"))
        max_overflow = int(os.getenv("DB_POOL_MAX_OVERFLOW", "0"))
        pool_timeout = int(os.getenv("DB_POOL_TIMEOUT", "60"))
        pool_recycle = int(os.getenv("DB_POOL_RECYCLE", "3600"))
        logging.info(
            f"Pool SQLAlchemy : size={pool_size}, max_overflow={max_overflow}, "
            f"timeout={pool_timeout}s, recycle={pool_recycle}s"
        )
        engine = create_engine(
            db_url,
            pool_pre_ping=True,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_timeout=pool_timeout,
            pool_recycle=pool_recycle,
            connect_args={"conv": mysql_conversions()} if db_url.startswith("mysql") else {},
            echo=False,
        )

        # --- LOGIQUE DE FILTRAGE ET REQUÊTES PERSONNALISÉES PAR INSTANCE ---
        custom_tables: dict[str, str] = {}
        table_queries_raw = os.getenv("TABLE_QUERIES", "{}")
        try:
            parsed_queries = json.loads(table_queries_raw)
            if isinstance(parsed_queries, dict):
                custom_tables.update(
                    {str(k): str(v) for k, v in parsed_queries.items()}
                )
        except json.JSONDecodeError as e:
            logging.error(f"Erreur lors du parsing de TABLE_QUERIES: {e}")

        from sqlalchemy import text

        # On normalise les clés en majuscules pour faciliter la comparaison avec Oracle (insensible à la casse)
        normalized_queries = {k.upper(): v for k, v in custom_tables.items()}

        # --- CONFIGURATION DYNAMIQUE DES RESSOURCES (Fix Arrow Nullability) ---
        def table_adapter_callback(table):
            """
            Callback dlt interceptant la réflexion SQLAlchemy AVANT la génération pyarrow.
            Cela force nullability=True au niveau le plus bas pour éviter les crashs Arrow.
            """
            try:
                for col in table.columns:
                    col.nullable = True
                logging.debug(
                    f"Nullability : {len(table.columns)} colonnes forcées à NULLABLE pour {table.name} (via table_adapter)"
                )
            except Exception as e:
                logging.debug(f"Info nullability (non critique) pour {table.name}: {e}")

            # Colonne calculée pour incremental_coalesce : déclarée ici pour que dlt
            # la type correctement. Le SELECT réel est injecté par query_adapter_callback.
            if table.name.lower() in coalesce_cursors and "dlt_cursor" not in table.c:
                table.append_column(
                    Column("dlt_cursor", sqltypes.DateTime, nullable=True)
                )

        def type_adapter_callback(sql_type):
            """INTERVAL PostgreSQL déclaré DOUBLE (secondes), cf. query_adapter_callback."""
            if isinstance(sql_type, postgresql.INTERVAL):
                return sqltypes.Double()
            return sql_type

        def query_adapter_callback(query, table, incremental=None, engine=None):
            """Pour les tables en incremental_coalesce : ajoute coalesce(col1, col2, ...)
            AS dlt_cursor et filtre côté serveur (WHERE coalesce(...) >= start_value).
            Les autres tables ne sont pas touchées (query renvoyée telle quelle).

            La borne est INCLUSIVE, pour coller au `range_start="closed"` que dlt
            applique par défaut côté client : dlt attend de recevoir les lignes
            égales à la borne et les déduplique via `unique_hashes`. Un `>` strict
            court-circuitait ce mécanisme et perdait DÉFINITIVEMENT toute ligne
            portant la valeur exacte du curseur (le last_value ne redescend jamais).
            Cas réel : curseur `coalesce(DAT_PAIE, DAT_MDT, DAT_MAJ)` sur SURFI.FAC_ENG,
            tronqué au jour => 605 lignes de paiement perdues en 5 jours ouvrés.

            `incremental.start_value` est déjà décalé du `lag` éventuel (dlt l'applique
            dans bind() via apply_lag_with_suppression) : le filtre serveur hérite donc
            automatiquement de la fenêtre, sans recalcul ici."""
            # MySQL : une colonne FLOAT (4 octets) est renvoyée en texte arrondie à
            # 6 chiffres significatifs (156.4858 et 156.4859 -> 156.486). `col + 0e0`
            # la fait passer en DOUBLE côté serveur : valeur stockée exacte.
            if hasattr(query, "selected_columns") and any(
                isinstance(c.type, mysql.FLOAT) for c in query.selected_columns
            ):
                query = query.with_only_columns(
                    *[
                        (c + literal_column("0e0")).label(c.name)
                        if isinstance(c.type, mysql.FLOAT)
                        else c
                        for c in query.selected_columns
                    ]
                )

            # PostgreSQL : un INTERVAL arrive en timedelta -> arrow duration[us],
            # type refusé par dlt (UnsupportedArrowTypeException). Converti en
            # secondes (DOUBLE) côté serveur ; le schéma suit via type_adapter_callback.
            if hasattr(query, "selected_columns") and any(
                isinstance(c.type, postgresql.INTERVAL) for c in query.selected_columns
            ):
                query = query.with_only_columns(
                    *[
                        cast(func.extract("epoch", c), sqltypes.Double).label(c.name)
                        if isinstance(c.type, postgresql.INTERVAL)
                        else c
                        for c in query.selected_columns
                    ]
                )

            limit = batch_rows.get(table.name.lower())
            if limit and incremental is not None:
                # Le lot s'arrête AVANT la valeur de curseur de la N-ième ligne
                # (`cursor < cutoff`), jamais au milieu d'une valeur : sans clé primaire,
                # dlt désactive la déduplication à la borne et filtre `> last_value`
                # côté client, ce qui perdrait les lignes à égalité restées hors du lot.
                # Le lot doit donc dépasser le nombre de lignes par valeur de curseur.
                col = table.c[incremental.cursor_path]
                cutoff_query = (
                    query.with_only_columns(col).order_by(col).offset(limit).limit(1)
                )
                # Les lignes à égalité avec start_value (relues par le `>=` de dlt,
                # déjà chargées) ne doivent pas compter dans l'offset : sinon le lot
                # cale dès que deux valeurs consécutives dépassent N lignes.
                if incremental.start_value is not None:
                    cutoff_query = cutoff_query.where(col > incremental.start_value)
                with engine.connect() as conn:
                    cutoff = conn.execute(cutoff_query).scalar()
                logging.info(
                    f"{table.name} : lot incrémental de {limit} lignes, "
                    f"{incremental.cursor_path} < {cutoff}"
                )
                return query if cutoff is None else query.where(col < cutoff)
            cols = coalesce_cursors.get(table.name.lower())
            if not cols:
                return query
            # Résolution insensible à la casse vers les noms de colonnes réels (Oracle = MAJ).
            by_lower = {
                c.name.lower(): c.name
                for c in table.columns
                if c.name.lower() != "dlt_cursor"
            }
            resolved = [by_lower[c.lower()] for c in cols if c.lower() in by_lower]
            if not resolved:
                logging.warning(
                    f"incremental_coalesce ignoré pour {table.name} : colonnes {cols} introuvables."
                )
                return query
            expr = "coalesce(" + ", ".join(resolved) + ")"
            base = f"SELECT src.*, {expr} AS dlt_cursor FROM {table.fullname} src"
            if incremental is not None and incremental.start_value is not None:
                return text(f"{base} WHERE {expr} >= :start_value").bindparams(
                    start_value=incremental.start_value
                )
            return text(base)

        # Chargement de la source SQL Database avec le callback d'adaptation
        # --- SÉLECTION DES TABLES STANDARDS (Discovery) ---
        # On utilise l'inspecteur SQLAlchemy pour lister les tables AVANT d'initialiser dlt.
        # Cela permet d'empêcher dlt de refléter des tables que l'on va traiter manuellement.
        from sqlalchemy import inspect

        inspector = inspect(engine)
        all_db_tables = inspector.get_table_names(schema=db_schema)

        discovery_selected = [
            n for n in all_db_tables if not n.upper().startswith("BIN$")
        ]

        # Correction du mapping : on garde les noms originaux de la base source
        # (indispensable pour Oracle qui est sensible à la casse (majuscules)).

        # Filtres inclusion/exclusion/prefix
        if tables_exclude:
            exclude_list = [t.strip().lower() for t in tables_exclude.split(",")]
            discovery_selected = [
                n for n in discovery_selected if n.lower() not in exclude_list
            ]

        if tables_include:
            include_list = [t.strip().lower() for t in tables_include.split(",")]
            discovery_selected = [
                n for n in discovery_selected if n.lower() in include_list
            ]

        if tables_prefix:
            prefix = tables_prefix.strip().lower()
            discovery_selected = [
                n for n in discovery_selected if n.lower().startswith(prefix)
            ]

        # On EXCLUT les tables qui ont un SQL personnalisé de la découverte automatique
        # pour éviter toute réflexion de colonnes indésirables par dlt.
        final_discovery_names = [
            n for n in discovery_selected if n.upper() not in normalized_queries
        ]

        logging.info(
            f"Tables sélectionnées pour la découverte automatique : {final_discovery_names}"
        )

        # Chargement de la source SQL Database UNIQUEMENT pour les tables standards
        chunk_size = int(os.getenv("SQL_CHUNK_SIZE", "100000"))
        source = sql_database(
            engine,
            schema=db_schema,
            chunk_size=chunk_size,
            table_names=final_discovery_names,  # On limite la réflexion à ces tables uniquement
            table_adapter_callback=table_adapter_callback,
            query_adapter_callback=query_adapter_callback,
            type_adapter_callback=type_adapter_callback,
        )

        # On renomme la source pour forcer dlt à ignorer l'ancien schéma pollué
        # (dlt stocke le schéma par nom de source dans BigQuery)
        source = source.clone(with_name=f"source_{bq_dataset_id}")

        # On définit ces ressources manuellement à partir du SQL pour éviter que dlt
        # ne reflète les colonnes sensibles de la table Oracle d'origine.
        def make_manual_resource(name, sql, chunk_size):
            """Crée une ressource dlt manuelle sans aucune réflexion automatique."""

            @dlt.resource(name=name, write_disposition=global_write_disposition)
            def manual_resource_gen():
                # On utilise engine.connect() directement pour plus de légèreté
                with engine.connect() as conn:
                    # stream_results=True (si supporté) aide à la mémoire
                    result = conn.execution_options(yield_per=chunk_size).execute(
                        text(sql)
                    )
                    for row in result:
                        yield dict(row._mapping)

            return manual_resource_gen

        custom_resources = []
        for t_name, custom_sql in custom_tables.items():
            logging.info(f"Préparation de la ressource manuelle : {t_name}")
            custom_resources.append(
                make_manual_resource(t_name, custom_sql, chunk_size)
            )

        # On ajoute les ressources manuelles (propres) à la source dlt
        for res in custom_resources:
            source.resources[res.name] = res

        selected = list(source.resources.keys())

        # Utilisation du normaliseur natif de la source
        naming = source.schema.naming

        def normalize_col(col):
            if not col:
                return col
            if isinstance(col, str):
                return naming.normalize_identifier(col)
            if isinstance(col, list):
                return [naming.normalize_identifier(c) for c in col]
            return col

        # --- COMMENTAIRES DE COLONNES (descriptions vers BigQuery) ---
        # Récupère les commentaires de colonnes côté source (Oracle ALL_COL_COMMENTS,
        # PostgreSQL pg_description) et les expose comme "description" sur les colonnes BQ.
        # Ignoré pour les autres bases. Non bloquant en cas d'échec.
        col_comments: dict[str, dict[str, str]] = {}
        db_url_lower = db_url.lower()
        comment_rows = []
        try:
            if "oracle" in db_url_lower:
                owner = (db_schema or "").strip().upper()
                with engine.connect() as conn:
                    if not owner:
                        owner = conn.execute(text("SELECT USER FROM DUAL")).scalar()
                    comment_rows = list(
                        conn.execute(
                            text(
                                "SELECT TABLE_NAME, COLUMN_NAME, COMMENTS FROM ALL_COL_COMMENTS "
                                "WHERE OWNER = :owner AND COMMENTS IS NOT NULL "
                                "AND SUBSTR(TABLE_NAME, 1, 4) != 'BIN$'"
                            ),
                            {"owner": owner},
                        ).fetchall()
                    )
            elif "postgres" in db_url_lower:
                pg_schema = (db_schema or "public").strip()
                with engine.connect() as conn:
                    comment_rows = list(
                        conn.execute(
                            text(
                                "SELECT c.table_name, c.column_name, pgd.description "
                                "FROM information_schema.columns c "
                                "JOIN pg_catalog.pg_statio_all_tables st "
                                "  ON c.table_schema = st.schemaname AND c.table_name = st.relname "
                                "JOIN pg_catalog.pg_description pgd "
                                "  ON pgd.objoid = st.relid AND pgd.objsubid = c.ordinal_position "
                                "WHERE c.table_schema = :schema AND pgd.description IS NOT NULL"
                            ),
                            {"schema": pg_schema},
                        ).fetchall()
                    )
            for t_name, c_name, comment in comment_rows:
                t_key = naming.normalize_identifier(t_name)
                c_key = naming.normalize_identifier(c_name)
                col_comments.setdefault(t_key, {})[c_key] = comment
            if col_comments:
                logging.info(
                    f"Commentaires de colonnes récupérés pour {len(col_comments)} tables."
                )
        except Exception as e:
            logging.warning(f"Récupération des commentaires de colonnes ignorée : {e}")

        # --- APPLICATION DES CONFIGURATIONS SPÉCIFIQUES (Incrémental, PK, Partitionnement) ---
        for res_name in selected:
            res = source.resources[res_name]
            t_name_upper = res_name.upper()
            res_name_normalized = naming.normalize_identifier(res_name)

            # Recherche de config spécifique (insensible à la casse)
            config = table_configs.get(res_name.lower()) or {}

            inc_col = normalize_col(config.get("incremental") or global_incremental_col)
            pk_col = normalize_col(config.get("primary_key") or global_primary_key)
            w_disp = config.get("write_disposition") or global_write_disposition
            partition_col = normalize_col(config.get("partition"))
            cluster_cols = normalize_col(config.get("cluster"))

            # Cursor calculé : coalesce(col1, col2, ...) exposé en dlt_cursor par
            # query_adapter_callback. Capte inserts ET updates en un seul passage.
            if config.get("incremental_coalesce"):
                if config.get("incremental"):
                    logging.error(
                        f"{res_name} : 'incremental' et 'incremental_coalesce' sont mutuellement exclusifs."
                    )
                    sys.exit(1)
                if not pk_col:
                    logging.error(
                        f"{res_name} : 'incremental_coalesce' exige 'primary_key' (merge sur la PK)."
                    )
                    sys.exit(1)
                inc_col = "dlt_cursor"
                if not config.get("write_disposition"):
                    w_disp = "merge"

            if config.get("incremental_batch_rows") and not config.get("incremental"):
                logging.error(
                    f"{res_name} : 'incremental_batch_rows' exige 'incremental' "
                    "(incompatible avec 'incremental_coalesce')."
                )
                sys.exit(1)

            # --- LAG (fenêtre de rattrapage) ---
            # Un curseur assis sur une date MÉTIER (date de paiement, de mandat...)
            # n'est pas un horodatage de modification : la valeur peut être écrite
            # en base plusieurs jours après la date qu'elle porte, voire être dans
            # le futur (date de valeur). Comme `last_value` ne redescend jamais, ces
            # lignes passent sous la borne et sont perdues définitivement.
            # `lag` fait repartir le filtre de last_value - N, côté client ET côté
            # serveur (start_value est déjà décalé par dlt dans bind()).
            # Mesuré sur SURFI.FAC_ENG : le curseur a sauté au lundi 24/08 dès le
            # run du samedi 22/08 (mandats en date de valeur), gelant la table.
            # Unité dlt : SECONDES pour un curseur datetime, jours pour une date
            # pure (cf. dlt/extract/incremental/lag.py) — nos curseurs remontent
            # d'Oracle en datetime, d'où la conversion en secondes.
            lag_days_raw = config.get("incremental_lag_days")
            if lag_days_raw is None:
                lag_days_raw = global_incremental_lag_days
            inc_lag_seconds = None
            if lag_days_raw is not None and inc_col:
                try:
                    lag_days = float(lag_days_raw)
                except (TypeError, ValueError):
                    logging.error(
                        f"{res_name} : 'incremental_lag_days' doit être un nombre "
                        f"(reçu {lag_days_raw!r})."
                    )
                    sys.exit(1)
                if lag_days < 0:
                    logging.error(
                        f"{res_name} : 'incremental_lag_days' doit être positif."
                    )
                    sys.exit(1)
                if lag_days > 0:
                    # En dehors du merge, relire une fenêtre passée duplique les
                    # lignes (append) ou remplace la table par le seul delta (replace).
                    if w_disp != "merge" or not pk_col:
                        logging.error(
                            f"{res_name} : 'incremental_lag_days' exige "
                            f"write_disposition='merge' + 'primary_key' "
                            f"(actuel : {w_disp!r}, pk={pk_col!r}) — sinon doublons."
                        )
                        sys.exit(1)
                    inc_lag_seconds = lag_days * 86400
                    logging.info(
                        f"{res_name} : lag incrémental de {lag_days:g} jour(s) "
                        f"({inc_lag_seconds:.0f}s) sur le curseur {inc_col}."
                    )

            # Inclusion de colonnes (liste blanche — prioritaire sur exclude)
            table_include = config.get("include") or []
            if isinstance(table_include, str):
                table_include = [table_include]
            include_cols = normalize_col(table_include)

            # Fusion des exclusions spécifiques et globales
            table_exclude = config.get("exclude") or []
            if isinstance(table_exclude, str):
                table_exclude = [table_exclude]

            combined_exclude = list(set(table_exclude + global_exclude_list))
            exclude_cols = normalize_col(combined_exclude)

            # Si une liste d'inclusion est définie et que des colonnes sont connues (réflexion auto),
            # on calcule l'exclusion par différence : toutes les colonnes non listées sont exclues.
            # Non applicable aux ressources manuelles (TABLE_QUERIES) sans schéma réfléchi.
            if include_cols:
                if res.columns:
                    all_cols = list(res.columns.keys())
                    derived_exclude = [c for c in all_cols if c not in include_cols]
                    exclude_cols = derived_exclude
                    logging.info(
                        f"Inclusion de colonnes pour {res_name} : {include_cols} → {len(derived_exclude)} colonnes exclues"
                    )
                else:
                    logging.warning(
                        f"'include' ignoré pour {res_name} : schéma non disponible "
                        "(ressource manuelle via TABLE_QUERIES — filtrer directement dans le SQL)."
                    )

            cursor_missing = config.get(
                "on_cursor_value_missing", global_cursor_missing
            )

            hints = {}
            if inc_col:
                hints["incremental"] = dlt.sources.incremental(
                    inc_col,
                    on_cursor_value_missing=cursor_missing,
                    lag=inc_lag_seconds,
                )
            if pk_col:
                hints["primary_key"] = pk_col
            if w_disp:
                hints["write_disposition"] = w_disp

            # Exclusion de colonnes (données + schéma)
            if exclude_cols:
                if isinstance(exclude_cols, str):
                    exclude_cols = [exclude_cols]
                cols_to_skip = list(exclude_cols)

                # Filtre les données (bug closure corrigé via arg par défaut)
                # Gère les deux modes DLT : dict (json) et pyarrow.Table (parquet/arrow)
                def _make_col_filter(skip_cols: list):
                    skip_set = set(skip_cols)

                    def _filter(item, meta=None):
                        if item is None:
                            return None
                        if hasattr(item, "column_names"):
                            # Mode parquet/arrow : item est un pyarrow.Table
                            cols_to_keep = [
                                c for c in item.column_names if c not in skip_set
                            ]
                            return item.select(cols_to_keep)
                        return {k: v for k, v in item.items() if k not in skip_set}

                    return _filter

                res.add_map(_make_col_filter(cols_to_skip))

                # Supprime les colonnes du schéma DLT pour qu'elles n'apparaissent pas dans BQ
                for col in cols_to_skip:
                    try:
                        del res.columns[col]
                    except (KeyError, TypeError):
                        pass
                logging.info(
                    f"Colonnes exclues (données + schéma) pour {res_name} : {cols_to_skip}"
                )

            # Partitionnement et clustering BigQuery via l'adapter dédié
            # Cela empêche l'auto-partitionnement de DLT et donne un contrôle explicite
            adapter_kwargs = {}
            if partition_col:
                adapter_kwargs["partition"] = partition_col
            if cluster_cols:
                if isinstance(cluster_cols, str):
                    cluster_cols = [cluster_cols]
                adapter_kwargs["cluster"] = list(cluster_cols)

            if adapter_kwargs:
                bigquery_adapter(res, **adapter_kwargs)
                logging.info(
                    f"BigQuery adapter appliqué pour {res_name}: {adapter_kwargs}"
                )

            if hints:
                res.apply_hints(**hints)
                logging.info(f"Configuration appliquée pour {res_name}: {hints}")

            # Hints utilisateur par colonne (ex: data_type="wei" pour BIGNUMERIC,
            # ou {"data_type": "decimal", "precision": 31, "scale": 2})
            table_columns_raw = config.get("columns") or {}
            table_columns = {normalize_col(k): v for k, v in table_columns_raw.items()}

            # Force nullability sur TOUTES les colonnes + merge des hints utilisateur
            if res.columns:
                force_null_hints = {c: {"nullable": True} for c in res.columns}
                for col_name, col_hint in table_columns.items():
                    if col_name in force_null_hints:
                        force_null_hints[col_name].update(col_hint)
                    else:
                        logging.warning(
                            f"Column hint ignoré pour {res_name}.{col_name} : "
                            "colonne absente du schéma (peut-être exclue ou non réfléchie)"
                        )
                # Descriptions issues des commentaires source (un hint utilisateur explicite gagne)
                for col_name, comment in col_comments.get(
                    res_name_normalized, {}
                ).items():
                    if col_name in force_null_hints:
                        force_null_hints[col_name].setdefault("description", comment)
                res.apply_hints(columns=force_null_hints)
                logging.debug(
                    f"Schéma : {len(force_null_hints)} colonnes forcées à NULLABLE pour {res_name}"
                )

        logging.info(f"Ressources prêtes pour le transfert : {selected}")

        # Exécution
        try:
            # Nettoyage optionnel des pending packages laissés par un run précédent qui aurait
            # crashé entre extract et load. Sans PVC monté sur ~/.dlt, les pending packages
            # sont éphémères ; cette option est utile uniquement si le state DLT est persisté.
            if os.getenv("DROP_PENDING_PACKAGES", "false").lower() == "true":
                pipeline.drop_pending_packages()
                logging.info("Pending packages supprimés (DROP_PENDING_PACKAGES=true).")

            logging.info("Exécution de la pipeline...")
            # On ne passe plus write_disposition globalement à run() car cela réinitialise l'état incrémental.
            # Le mode par défaut (replace) est déjà appliqué individuellement à chaque ressource via les hints
            load_info = pipeline.run(source, loader_file_format=loader_format)
            logging.info(f"Pipeline terminée avec succès. Info: {load_info}")
        except Exception as e:
            error_msg = f"!!! CRASH FATAL (pipeline.run) !!! : {str(e)}"
            # Tentative de récupération des détails BigQuery
            details = getattr(e, "details", None) or getattr(e, "message", None)
            if details:
                error_msg += f"\nDétails: {details}"

            print(error_msg)
            import traceback

            traceback.print_exc()
            with open("/tmp/error_trace.log", "w") as f:
                f.write(error_msg + "\n")
                f.write(traceback.format_exc())
            logging.error(
                f"Erreur lors de l'exécution de la pipeline: {e}", exc_info=True
            )
            sys.exit(1)
    except Exception as e:
        error_msg = f"!!! CRASH GLOBAL (run_pipeline) !!! : {str(e)}"
        print(error_msg)
        import traceback

        traceback.print_exc()
        with open("/tmp/error_trace_global.log", "w") as f:
            f.write(error_msg + "\n")
            f.write(traceback.format_exc())
        logging.error(f"Erreur globale dans run_pipeline: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    run_pipeline()
