package presto

import "testing"

func TestFormatTypeName(t *testing.T) {
	for _, tc := range []struct {
		typeName string
		want     string
	}{
		{"array(integer)", "ARRAY(INTEGER)"},
		{"map(varchar(3),decimal(10,2))", "MAP(VARCHAR(3),DECIMAL(10,2))"},
		{"row(x varchar,y integer)", "ROW(x VARCHAR,y INTEGER)"},
		{`row("MyField" integer,"other, field" varchar)`, `ROW("MyField" INTEGER,"other, field" VARCHAR)`},
		{`row("a ""quoted"" field" integer)`, `ROW("a ""quoted"" field" INTEGER)`},
		{"row(integer,varchar(1))", "ROW(INTEGER,VARCHAR(1))"},
		{"row(timestamp with time zone,interval day to second)", "ROW(TIMESTAMP WITH TIME ZONE,INTERVAL DAY TO SECOND)"},
		{"row(ts timestamp with time zone,i interval year to month)", "ROW(ts TIMESTAMP WITH TIME ZONE,i INTERVAL YEAR TO MONTH)"},
		{"array(row(Inner row(Deep bigint),x map(integer,array(boolean))))", "ARRAY(ROW(Inner ROW(Deep BIGINT),x MAP(INTEGER,ARRAY(BOOLEAN))))"},
		{"map(varchar(3), decimal(10, 2))", "MAP(VARCHAR(3), DECIMAL(10, 2))"},
		{`row(x varchar, "y, z" integer, row(a bigint, b boolean))`, `ROW(x VARCHAR, "y, z" INTEGER, ROW(a BIGINT, b BOOLEAN))`},
		{"row(row(a bigint),decimal(10, 2))", "ROW(ROW(a BIGINT),DECIMAL(10, 2))"},
		{"row(timestamp(3) with time zone,ts timestamp(3) with time zone)", "ROW(TIMESTAMP(3) WITH TIME ZONE,ts TIMESTAMP(3) WITH TIME ZONE)"},
	} {
		t.Run(tc.typeName, func(t *testing.T) {
			if got := formatTypeName(tc.typeName); got != tc.want {
				t.Errorf("formatTypeName(%q) = %q, want %q", tc.typeName, got, tc.want)
			}
		})
	}
}
