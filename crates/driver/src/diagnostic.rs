//! Diagnostic records of the ODBC handles (`SQLGetDiagRec`, `SQLGetDiagField`).

use odbc_defs::*;

macro_rules! sql_states {
    ($($name:ident => $code:literal,)*) => {
        /// The SQLSTATEs of the ODBC specification.
        #[allow(non_camel_case_types, dead_code, reason = "named after the SQLSTATE they stand for, the full table")]
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum SqlState {
            $($name,)*
        }

        impl SqlState {
            pub(crate) fn code(self) -> &'static str {
                match self {
                    $(SqlState::$name => $code,)*
                }
            }
        }
    };
}

sql_states! {
    ST_01000 => "01000",
    ST_01001 => "01001",
    ST_01002 => "01002",
    ST_01003 => "01003",
    ST_01004 => "01004",
    ST_01006 => "01006",
    ST_01007 => "01007",
    ST_01S00 => "01S00",
    ST_01S01 => "01S01",
    ST_01S02 => "01S02",
    ST_01S06 => "01S06",
    ST_01S07 => "01S07",
    ST_01S08 => "01S08",
    ST_01S09 => "01S09",
    ST_07002 => "07002",
    ST_07005 => "07005",
    ST_07006 => "07006",
    ST_07007 => "07007",
    ST_07009 => "07009",
    ST_07S01 => "07S01",
    ST_08001 => "08001",
    ST_08002 => "08002",
    ST_08003 => "08003",
    ST_08004 => "08004",
    ST_08007 => "08007",
    ST_08S01 => "08S01",
    ST_0A000 => "0A000",
    ST_21S01 => "21S01",
    ST_21S02 => "21S02",
    ST_22001 => "22001",
    ST_22002 => "22002",
    ST_22003 => "22003",
    ST_22007 => "22007",
    ST_22008 => "22008",
    ST_22012 => "22012",
    ST_22015 => "22015",
    ST_22018 => "22018",
    ST_22019 => "22019",
    ST_22025 => "22025",
    ST_22026 => "22026",
    ST_23000 => "23000",
    ST_24000 => "24000",
    ST_25000 => "25000",
    ST_25S01 => "25S01",
    ST_25S02 => "25S02",
    ST_25S03 => "25S03",
    ST_28000 => "28000",
    ST_34000 => "34000",
    ST_3C000 => "3C000",
    ST_3D000 => "3D000",
    ST_3F000 => "3F000",
    ST_40001 => "40001",
    ST_40002 => "40002",
    ST_40003 => "40003",
    ST_42000 => "42000",
    ST_42S01 => "42S01",
    ST_42S02 => "42S02",
    ST_42S11 => "42S11",
    ST_42S12 => "42S12",
    ST_42S21 => "42S21",
    ST_42S22 => "42S22",
    ST_44000 => "44000",
    ST_HY000 => "HY000",
    ST_HY001 => "HY001",
    ST_HY003 => "HY003",
    ST_HY004 => "HY004",
    ST_HY007 => "HY007",
    ST_HY008 => "HY008",
    ST_HY009 => "HY009",
    ST_HY010 => "HY010",
    ST_HY011 => "HY011",
    ST_HY012 => "HY012",
    ST_HY013 => "HY013",
    ST_HY014 => "HY014",
    ST_HY015 => "HY015",
    ST_HY016 => "HY016",
    ST_HY017 => "HY017",
    ST_HY018 => "HY018",
    ST_HY019 => "HY019",
    ST_HY020 => "HY020",
    ST_HY021 => "HY021",
    ST_HY024 => "HY024",
    ST_HY090 => "HY090",
    ST_HY091 => "HY091",
    ST_HY092 => "HY092",
    ST_HY095 => "HY095",
    ST_HY096 => "HY096",
    ST_HY097 => "HY097",
    ST_HY098 => "HY098",
    ST_HY099 => "HY099",
    ST_HY100 => "HY100",
    ST_HY101 => "HY101",
    ST_HY103 => "HY103",
    ST_HY104 => "HY104",
    ST_HY105 => "HY105",
    ST_HY106 => "HY106",
    ST_HY107 => "HY107",
    ST_HY109 => "HY109",
    ST_HY110 => "HY110",
    ST_HY111 => "HY111",
    ST_HY114 => "HY114",
    ST_HY115 => "HY115",
    ST_HY117 => "HY117",
    ST_HY121 => "HY121",
    ST_HYC00 => "HYC00",
    ST_HYT00 => "HYT00",
    ST_HYT01 => "HYT01",
    ST_IM001 => "IM001",
    ST_IM002 => "IM002",
    ST_IM003 => "IM003",
    ST_IM004 => "IM004",
    ST_IM005 => "IM005",
    ST_IM006 => "IM006",
    ST_IM007 => "IM007",
    ST_IM008 => "IM008",
    ST_IM009 => "IM009",
    ST_IM010 => "IM010",
    ST_IM011 => "IM011",
    ST_IM012 => "IM012",
    ST_IM014 => "IM014",
    ST_IM015 => "IM015",
    ST_IM017 => "IM017",
    ST_IM018 => "IM018",
    ST_S1118 => "S1118",
}

// The SQLSTATEs whose subclass ODBC 3 defines (`SQL_DIAG_SUBCLASS_ORIGIN`).
const ODBC3_SUBCLASS_ORIGIN: &[&str] = &[
    "01S00", "01S01", "01S02", "01S06", "01S07", "07S01", "08S01", "21S01", "21S02", "25S01",
    "25S02", "25S03", "42S01", "42S02", "42S11", "42S12", "42S21", "42S22", "HY095", "HY097",
    "HY098", "HY099", "HY100", "HY101", "HY105", "HY107", "HY109", "HY110", "HY111", "HYT00",
    "HYT01", "IM001", "IM002", "IM003", "IM004", "IM005", "IM006", "IM007", "IM008", "IM010",
    "IM011", "IM012",
];

#[derive(Debug, Clone)]
pub(crate) struct DiagRecord {
    pub(crate) sql_diag_column_number: SQLINTEGER,
    pub(crate) sql_diag_native: SQLINTEGER,
    pub(crate) sql_diag_row_number: SQLLEN,
    pub(crate) sql_diag_server_name: String,
    pub(crate) sql_diag_sqlstate: String,
    pub(crate) sql_diag_message_text: String,
}

impl DiagRecord {
    pub(crate) fn new(msg: &str, sqlstate: SqlState, server_name: &str) -> Self {
        DiagRecord {
            sql_diag_column_number: SQL_NO_COLUMN_NUMBER,
            sql_diag_native: 0,
            sql_diag_row_number: SQL_NO_ROW_NUMBER,
            sql_diag_server_name: server_name.to_owned(),
            sql_diag_sqlstate: sqlstate.code().to_owned(),
            sql_diag_message_text: msg.to_owned(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DiagHeader {
    pub(crate) sql_diag_cursor_row_count: SQLLEN,
    pub(crate) sql_diag_dynamic_function_code: SQLINTEGER,
    pub(crate) sql_diag_return_code: SQLRETURN,
}

#[derive(Debug, Default)]
pub(crate) struct OdbcDiagnostic {
    pub(crate) header: DiagHeader,
    pub(crate) diag_records: Vec<DiagRecord>,
}

impl OdbcDiagnostic {
    pub(crate) fn is_diag_record_field(rec_field: SQLSMALLINT) -> bool {
        matches!(
            rec_field,
            SQL_DIAG_CLASS_ORIGIN
                | SQL_DIAG_COLUMN_NUMBER
                | SQL_DIAG_CONNECTION_NAME
                | SQL_DIAG_MESSAGE_TEXT
                | SQL_DIAG_NATIVE
                | SQL_DIAG_ROW_NUMBER
                | SQL_DIAG_SERVER_NAME
                | SQL_DIAG_SQLSTATE
                | SQL_DIAG_SUBCLASS_ORIGIN
        )
    }

    /// Formats the message as `[vendor][component][data source] text`, see "Diagnostic Messages" in the ODBC docs.
    pub(crate) fn format_diagnostic_message(
        diag_record: &mut DiagRecord,
        data_source: &str,
        component: &str,
    ) {
        let mut msg = String::from("ODBC_DuckDB");
        if !data_source.is_empty() {
            msg += "->";
            msg += data_source;
        }
        if !component.is_empty() {
            msg += "->";
            msg += component;
        }
        msg += "\n";
        msg += &diag_record.sql_diag_message_text;
        diag_record.sql_diag_message_text = msg;
    }

    pub(crate) fn add_diag_record(&mut self, diag_record: DiagRecord) {
        self.diag_records.push(diag_record);
    }

    pub(crate) fn get_total_records(&self) -> usize {
        self.diag_records.len()
    }

    pub(crate) fn clean(&mut self) {
        self.header = DiagHeader::default();
        self.diag_records.clear();
    }

    pub(crate) fn get_diag_dynamic_function(&self) -> &'static str {
        match self.header.sql_diag_dynamic_function_code {
            SQL_DIAG_ALTER_DOMAIN => "ALTER DOMAIN",
            SQL_DIAG_ALTER_TABLE => "ALTER TABLE",
            SQL_DIAG_CREATE_ASSERTION => "CREATE ASSERTION",
            SQL_DIAG_CREATE_CHARACTER_SET => "CREATE CHARACTER SET",
            SQL_DIAG_CREATE_COLLATION => "CREATE COLLATION",
            SQL_DIAG_CREATE_DOMAIN => "CREATE DOMAIN",
            SQL_DIAG_CREATE_INDEX => "CREATE INDEX",
            SQL_DIAG_CREATE_TABLE => "CREATE TABLE",
            SQL_DIAG_CREATE_VIEW => "CREATE VIEW",
            SQL_DIAG_SELECT_CURSOR => "SELECT CURSOR",
            SQL_DIAG_DYNAMIC_DELETE_CURSOR => "DYNAMIC DELETE CURSOR",
            SQL_DIAG_DELETE_WHERE => "DELETE WHERE",
            SQL_DIAG_DROP_ASSERTION => "DROP ASSERTION",
            SQL_DIAG_DROP_CHARACTER_SET => "DROP CHARACTER SET",
            SQL_DIAG_DROP_COLLATION => "DROP COLLATION",
            SQL_DIAG_DROP_DOMAIN => "DROP DOMAIN",
            SQL_DIAG_DROP_INDEX => "DROP INDEX",
            SQL_DIAG_DROP_SCHEMA => "DROP SCHEMA",
            SQL_DIAG_DROP_TABLE => "DROP TABLE",
            SQL_DIAG_DROP_TRANSLATION => "DROP TRANSLATION",
            SQL_DIAG_DROP_VIEW => "DROP VIEW",
            SQL_DIAG_GRANT => "GRANT",
            SQL_DIAG_INSERT => "INSERT",
            SQL_DIAG_CALL => "CALL",
            SQL_DIAG_REVOKE => "REVOKE",
            SQL_DIAG_CREATE_SCHEMA => "CREATE SCHEMA",
            SQL_DIAG_CREATE_TRANSLATION => "CREATE TRANSLATION",
            SQL_DIAG_DYNAMIC_UPDATE_CURSOR => "DYNAMIC UPDATE CURSOR",
            SQL_DIAG_UPDATE_WHERE => "UPDATE WHERE",
            _ => "",
        }
    }

    pub(crate) fn verify_record_index(&self, rec_idx: SQLINTEGER) -> bool {
        rec_idx >= 0 && (rec_idx as usize) < self.diag_records.len()
    }

    pub(crate) fn get_diag_class_origin(&self, rec_idx: usize) -> &'static str {
        if self.diag_records[rec_idx].sql_diag_sqlstate.contains("IM") {
            "ODBC 3.0"
        } else {
            "ISO 9075"
        }
    }

    pub(crate) fn get_diag_subclass_origin(&self, rec_idx: usize) -> &'static str {
        let sqlstate = self.diag_records[rec_idx].sql_diag_sqlstate.as_str();
        if ODBC3_SUBCLASS_ORIGIN.contains(&sqlstate) {
            "ODBC 3.0"
        } else {
            "ISO 9075"
        }
    }
}
