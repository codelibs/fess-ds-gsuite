/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.gsuite;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.Level;
import org.codelibs.fess.crawler.filter.UrlFilter;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.junit.jupiter.api.Test;

/**
 * Tests for the warning about Drive permissions that no script applies.
 */
public class GoogleDriveDataStorePermissionWarningTest extends UnitDsTestCase {

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Test
    public void test_storeData_noRoleScript_warnsOnce() {
        final List<String> warnings = warnings(Map.of("title", "file.name"));

        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).contains("role=file.roles"));
    }

    @Test
    public void test_storeData_roleScript_noWarning() {
        assertEquals(List.of(), warnings(Map.of("role", "file.roles")));
    }

    /** Runs storeData without crawling anything and returns the data store's WARN messages. */
    private List<String> warnings(final Map<String, String> scriptMap) {
        final GoogleDriveDataStore dataStore = new GoogleDriveDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return null;
            }

            @Override
            protected GSuiteClient createClient(final DataStoreParams paramMap) {
                return null;
            }

            @Override
            protected void storeFiles(final DataConfig dataConfig, final IndexUpdateCallback callback, final Map<String, Object> configMap,
                    final DataStoreParams paramMap, final Map<String, String> scripts, final Map<String, Object> defaultDataMap,
                    final GSuiteClient client) {
                // nothing to crawl
            }
        };
        final DataStoreParams params = new DataStoreParams();
        params.put("crawl_target", "legacy");

        final TestLogAppender log = TestLogAppender.attachTo(GoogleDriveDataStore.class);
        try {
            dataStore.storeData(new DataConfig(), null, params, scriptMap, new HashMap<>());
            return log.messagesAt(Level.WARN);
        } finally {
            log.detach();
        }
    }
}
