CREATE TABLE institutes (
    id BIGINT NOT NULL,
    registry_no INT NOT NULL,
    title TEXT COLLATE pg_catalog."C" NOT NULL,
    region TEXT COLLATE pg_catalog."C" NOT NULL,
    founded DATE NULL,
    annual_budget DECIMAL(17,2) NULL,
    rank_no SMALLINT NOT NULL DEFAULT 1,
    seal BYTEA NULL,
    memo TEXT COLLATE pg_catalog."C" NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_institutes PRIMARY KEY (id),
    CONSTRAINT uq_institutes UNIQUE (registry_no),
    CONSTRAINT ck_institutes CHECK (rank_no > 0)
);

CREATE TABLE ports (
    id BIGINT NOT NULL,
    port_no INT NOT NULL,
    name_local TEXT COLLATE pg_catalog."C" NOT NULL,
    nation TEXT COLLATE pg_catalog."C" NOT NULL,
    latitude NUMERIC(10,6) NOT NULL,
    longitude NUMERIC(10,6) NOT NULL,
    opened DATE NULL,
    depth_m DECIMAL(12,5) NULL,
    berth_count INT NOT NULL DEFAULT 1,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_ports PRIMARY KEY (id),
    CONSTRAINT uq_ports UNIQUE (port_no),
    CONSTRAINT ck_ports CHECK (berth_count > 0)
);

CREATE TABLE vessels (
    id BIGINT NOT NULL,
    institute_id BIGINT NOT NULL,
    port_id BIGINT NOT NULL,
    hull_no BIGINT NOT NULL,
    title TEXT COLLATE pg_catalog."C" NOT NULL,
    launch_date DATE NOT NULL,
    capacity INT NOT NULL,
    hull_length DECIMAL(12,5) NULL,
    tonnage DECIMAL(17,2) NULL,
    transponder BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_vessels PRIMARY KEY (id),
    CONSTRAINT uq_vessels UNIQUE (hull_no),
    CONSTRAINT ck_vessels CHECK (capacity > 0),
    CONSTRAINT fk_vessels_institutes FOREIGN KEY (institute_id) REFERENCES institutes (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_vessels_ports FOREIGN KEY (port_id) REFERENCES ports (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_vessels_institutes ON vessels (institute_id);

CREATE INDEX ix_vessels_ports ON vessels (port_id);

CREATE TABLE researchers (
    id BIGINT NOT NULL,
    institute_id BIGINT NOT NULL,
    staff_no INT NOT NULL,
    given_name TEXT COLLATE pg_catalog."C" NOT NULL,
    surname TEXT COLLATE pg_catalog."C" NOT NULL,
    discipline TEXT COLLATE pg_catalog."C" NULL,
    hired DATE NOT NULL,
    active_flag SMALLINT NOT NULL DEFAULT 1,
    photo BYTEA NULL,
    email TEXT COLLATE pg_catalog."C" NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_researchers PRIMARY KEY (id),
    CONSTRAINT uq_researchers UNIQUE (institute_id,staff_no),
    CONSTRAINT ck_researchers CHECK (active_flag >= 0 AND active_flag <= 1),
    CONSTRAINT fk_researchers_institutes FOREIGN KEY (institute_id) REFERENCES institutes (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_researchers_institutes ON researchers (institute_id);

CREATE TABLE voyages (
    id BIGINT NOT NULL,
    vessel_id BIGINT NOT NULL,
    lead_id BIGINT NOT NULL,
    voyage_no INT NOT NULL,
    title TEXT COLLATE pg_catalog."C" NOT NULL,
    depart_on DATE NOT NULL,
    returning_on DATE NULL,
    budget DECIMAL(17,2) NOT NULL DEFAULT 0,
    goal TEXT COLLATE pg_catalog."C" NULL,
    track BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_voyages PRIMARY KEY (id),
    CONSTRAINT uq_voyages UNIQUE (vessel_id,voyage_no),
    CONSTRAINT fk_voyages_vessels FOREIGN KEY (vessel_id) REFERENCES vessels (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_voyages_researchers FOREIGN KEY (lead_id) REFERENCES researchers (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_voyages_vessels ON voyages (vessel_id);

CREATE INDEX ix_voyages_researchers ON voyages (lead_id);

CREATE INDEX ix_voyages_sort ON voyages (depart_on DESC,id);

CREATE TABLE legs (
    id BIGINT NOT NULL,
    voyage_id BIGINT NOT NULL,
    port_id BIGINT NOT NULL,
    seq_no SMALLINT NOT NULL,
    starts_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL,
    ends_at TIMESTAMP(6) WITHOUT TIME ZONE NULL,
    route_label TEXT COLLATE pg_catalog."C" NOT NULL,
    distance_nm DECIMAL(12,5) NOT NULL,
    fuel_cost DECIMAL(17,2) NULL,
    notes TEXT COLLATE pg_catalog."C" NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_legs PRIMARY KEY (id),
    CONSTRAINT uq_legs UNIQUE (voyage_id,seq_no),
    CONSTRAINT ck_legs CHECK (seq_no > 0),
    CONSTRAINT fk_legs_voyages FOREIGN KEY (voyage_id) REFERENCES voyages (id) ON DELETE CASCADE ON UPDATE NO ACTION,
    CONSTRAINT fk_legs_ports FOREIGN KEY (port_id) REFERENCES ports (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_legs_voyages ON legs (voyage_id);

CREATE INDEX ix_legs_ports ON legs (port_id);

CREATE TABLE stations (
    id BIGINT NOT NULL,
    leg_id BIGINT NOT NULL,
    code_no INT NOT NULL,
    latitude NUMERIC(10,6) NOT NULL,
    longitude NUMERIC(10,6) NOT NULL,
    depth_m DECIMAL(12,5) NOT NULL,
    surveyed_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL,
    water_temp DECIMAL(12,5) NULL,
    locality TEXT COLLATE pg_catalog."C" NULL,
    map_tile BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_stations PRIMARY KEY (id),
    CONSTRAINT uq_stations UNIQUE (leg_id,code_no),
    CONSTRAINT fk_stations_legs FOREIGN KEY (leg_id) REFERENCES legs (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_stations_legs ON stations (leg_id);

CREATE INDEX ix_stations_sort ON stations (surveyed_at DESC);

CREATE TABLE instruments (
    id BIGINT NOT NULL,
    institute_id BIGINT NOT NULL,
    unit_no INT NOT NULL,
    model_name TEXT COLLATE pg_catalog."C" NOT NULL,
    vendor TEXT COLLATE pg_catalog."C" NULL,
    installed DATE NULL,
    calibrated_at TIMESTAMP(6) WITHOUT TIME ZONE NULL,
    precision_ppm DECIMAL(12,5) NOT NULL,
    service_days SMALLINT NOT NULL DEFAULT 30,
    firmware BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_instruments PRIMARY KEY (id),
    CONSTRAINT uq_instruments UNIQUE (institute_id,unit_no),
    CONSTRAINT ck_instruments CHECK (service_days > 0),
    CONSTRAINT fk_instruments_institutes FOREIGN KEY (institute_id) REFERENCES institutes (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_instruments_institutes ON instruments (institute_id);

CREATE TABLE deployments (
    id BIGINT NOT NULL,
    station_id BIGINT NOT NULL,
    instrument_id BIGINT NOT NULL,
    operator_id BIGINT NOT NULL,
    opened_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL,
    closed_at TIMESTAMP(6) WITHOUT TIME ZONE NULL,
    depth_m DECIMAL(12,5) NOT NULL,
    battery_pct SMALLINT NOT NULL DEFAULT 100,
    purpose TEXT COLLATE pg_catalog."C" NOT NULL,
    log_data BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_deployments PRIMARY KEY (id),
    CONSTRAINT ck_deployments CHECK (battery_pct >= 0 AND battery_pct <= 100),
    CONSTRAINT fk_deployments_stations FOREIGN KEY (station_id) REFERENCES stations (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_deployments_instruments FOREIGN KEY (instrument_id) REFERENCES instruments (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_deployments_researchers FOREIGN KEY (operator_id) REFERENCES researchers (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_deployments_stations ON deployments (station_id);

CREATE INDEX ix_deployments_instruments ON deployments (instrument_id);

CREATE INDEX ix_deployments_researchers ON deployments (operator_id);

CREATE TABLE samples (
    deployment_id BIGINT NOT NULL,
    batch_no INT NOT NULL,
    collector_id BIGINT NOT NULL,
    tag_no BIGINT NOT NULL,
    sampled_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL,
    collected_on DATE NOT NULL,
    volume_ml DECIMAL(12,5) NOT NULL,
    description_text TEXT COLLATE pg_catalog."C" NOT NULL,
    barcode BYTEA NULL,
    temperature DECIMAL(12,5) NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_samples PRIMARY KEY (deployment_id,batch_no),
    CONSTRAINT uq_samples UNIQUE (tag_no),
    CONSTRAINT ck_samples CHECK (batch_no > 0),
    CONSTRAINT fk_samples_deployments FOREIGN KEY (deployment_id) REFERENCES deployments (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_samples_researchers FOREIGN KEY (collector_id) REFERENCES researchers (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_samples_researchers ON samples (collector_id);

CREATE TABLE aliquots (
    deployment_id BIGINT NOT NULL,
    batch_no INT NOT NULL,
    vial_no SMALLINT NOT NULL,
    institute_id BIGINT NOT NULL,
    amount_ml DECIMAL(12,5) NOT NULL,
    chilled_flag SMALLINT NOT NULL DEFAULT 0,
    stored_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL,
    expires_on DATE NULL,
    label_text TEXT COLLATE pg_catalog."C" NOT NULL,
    bag_seal BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_aliquots PRIMARY KEY (deployment_id,batch_no,vial_no),
    CONSTRAINT ck_aliquots CHECK (vial_no > 0),
    CONSTRAINT fk_aliquots_samples FOREIGN KEY (deployment_id,batch_no) REFERENCES samples (deployment_id,batch_no) ON DELETE CASCADE ON UPDATE NO ACTION,
    CONSTRAINT fk_aliquots_institutes FOREIGN KEY (institute_id) REFERENCES institutes (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_aliquots_institutes ON aliquots (institute_id);

CREATE TABLE assays (
    id BIGINT NOT NULL,
    deployment_id BIGINT NOT NULL,
    batch_no INT NOT NULL,
    vial_no SMALLINT NOT NULL,
    instrument_id BIGINT NOT NULL,
    researcher_id BIGINT NOT NULL,
    performed_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL,
    method_text TEXT COLLATE pg_catalog."C" NOT NULL,
    total_cost DECIMAL(17,2) NULL,
    repeat_count INT NOT NULL DEFAULT 1,
    protocol_hash BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_assays PRIMARY KEY (id),
    CONSTRAINT ck_assays CHECK (repeat_count > 0),
    CONSTRAINT fk_assays_aliquots FOREIGN KEY (deployment_id,batch_no,vial_no) REFERENCES aliquots (deployment_id,batch_no,vial_no) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_assays_instruments FOREIGN KEY (instrument_id) REFERENCES instruments (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_assays_researchers FOREIGN KEY (researcher_id) REFERENCES researchers (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_assays_aliquots ON assays (deployment_id,batch_no,vial_no);

CREATE INDEX ix_assays_instruments ON assays (instrument_id);

CREATE INDEX ix_assays_researchers ON assays (researcher_id);

CREATE TABLE readings (
    assay_id BIGINT NOT NULL,
    channel_no SMALLINT NOT NULL,
    observed_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL,
    analyte TEXT COLLATE pg_catalog."C" NOT NULL,
    unit_text TEXT COLLATE pg_catalog."C" NOT NULL,
    value_raw DECIMAL(18,7) NOT NULL,
    uncertainty DECIMAL(18,7) NULL,
    calibrated_value DECIMAL(18,7) NULL,
    quality_code INT NOT NULL DEFAULT 1,
    raw_packet BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_readings PRIMARY KEY (assay_id,channel_no),
    CONSTRAINT ck_readings CHECK (channel_no > 0),
    CONSTRAINT fk_readings_assays FOREIGN KEY (assay_id) REFERENCES assays (id) ON DELETE CASCADE ON UPDATE NO ACTION
);

CREATE INDEX ix_readings_sort ON readings (observed_at DESC,channel_no);

CREATE TABLE incidents (
    id BIGINT NOT NULL,
    deployment_id BIGINT NOT NULL,
    institute_id BIGINT NOT NULL,
    severity SMALLINT NOT NULL,
    detected_at TIMESTAMP(3) WITHOUT TIME ZONE NOT NULL,
    resolved_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    title TEXT COLLATE pg_catalog."C" NOT NULL,
    narrative TEXT COLLATE pg_catalog."C" NULL,
    repair_cost DECIMAL(17,2) NULL,
    attachment BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_incidents PRIMARY KEY (id),
    CONSTRAINT ck_incidents CHECK (severity > 0 AND severity <= 5),
    CONSTRAINT fk_incidents_deployments FOREIGN KEY (deployment_id) REFERENCES deployments (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_incidents_institutes FOREIGN KEY (institute_id) REFERENCES institutes (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_incidents_deployments ON incidents (deployment_id);

CREATE INDEX ix_incidents_institutes ON incidents (institute_id);

CREATE TABLE reports (
    id BIGINT NOT NULL,
    voyage_id BIGINT NOT NULL,
    editor_id BIGINT NOT NULL,
    version_no INT NOT NULL,
    published_on DATE NULL,
    headline TEXT COLLATE pg_catalog."C" NOT NULL,
    abstract_text TEXT COLLATE pg_catalog."C" NULL,
    page_count SMALLINT NOT NULL DEFAULT 1,
    checksum BYTEA NULL,
    contents BYTEA NULL,
    revision INT NOT NULL DEFAULT 1,
    recorded_at TIMESTAMP(3) WITHOUT TIME ZONE NULL,
    CONSTRAINT pk_reports PRIMARY KEY (id),
    CONSTRAINT uq_reports UNIQUE (voyage_id,version_no),
    CONSTRAINT ck_reports CHECK (page_count > 0),
    CONSTRAINT fk_reports_voyages FOREIGN KEY (voyage_id) REFERENCES voyages (id) ON DELETE NO ACTION ON UPDATE NO ACTION,
    CONSTRAINT fk_reports_researchers FOREIGN KEY (editor_id) REFERENCES researchers (id) ON DELETE NO ACTION ON UPDATE NO ACTION
);

CREATE INDEX ix_reports_voyages ON reports (voyage_id);

CREATE INDEX ix_reports_researchers ON reports (editor_id);
