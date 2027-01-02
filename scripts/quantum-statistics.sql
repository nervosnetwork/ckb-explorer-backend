-- Compatible with the Rails #2964 migration. Run once on each network database.
CREATE TABLE IF NOT EXISTS quantum_statistics (
    id bigserial PRIMARY KEY,
    stat_date date NOT NULL,
    sphincs_capacity numeric(30,0) NOT NULL DEFAULT 0,
    sphincs_dao_capacity numeric(30,0) NOT NULL DEFAULT 0,
    circulating_supply numeric(30,0) NOT NULL DEFAULT 0,
    sphincs_addresses_count bigint NOT NULL DEFAULT 0,
    sphincs_live_cells_count bigint NOT NULL DEFAULT 0,
    created_at timestamp(6) without time zone NOT NULL,
    updated_at timestamp(6) without time zone NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS index_quantum_statistics_on_stat_date
    ON quantum_statistics (stat_date);
