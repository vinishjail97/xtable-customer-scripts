package org.apache.xtable.sparkjobs;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;

@JsonIgnoreProperties(ignoreUnknown = true)
public class TableSyncMetadata {

    private static final ObjectMapper OBJECT_MAPPER =
            new ObjectMapper().registerModule(new JavaTimeModule());

    private String lastInstantSynced;
    private String sourceIdentifier;
    private String sourceTableFormat;

    // Jackson no-arg constructor
    public TableSyncMetadata() {}

    public String getLastInstantSynced() {
        return lastInstantSynced;
    }

    public void setLastInstantSynced(String lastInstantSynced) {
        this.lastInstantSynced = lastInstantSynced;
    }

    public String getSourceIdentifier() {
        return sourceIdentifier;
    }

    public void setSourceIdentifier(String sourceIdentifier) {
        this.sourceIdentifier = sourceIdentifier;
    }

    public String getSourceTableFormat() {
        return sourceTableFormat;
    }

    public void setSourceTableFormat(String sourceTableFormat) {
        this.sourceTableFormat = sourceTableFormat;
    }

    public static TableSyncMetadata fromJson(String json) throws IOException {
        return OBJECT_MAPPER.readValue(json, TableSyncMetadata.class);
    }
}
