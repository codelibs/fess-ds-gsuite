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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.FileTypeHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;

import com.google.api.services.drive.model.File;

/** What the data store logs about a file that could not be processed. */
public class FailedItemLogTest extends UnitDsTestCase {

    private static final String URL = "https://drive.google.com/file/d/abc123/view";

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Test
    public void test_processFile_logs_the_url_of_a_failed_file_and_none_of_its_values() {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
        ComponentUtil.register(new PermissionHelper(), "permissionHelper");
        final List<String> failureUrls = new ArrayList<>();
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                failureUrls.add(url);
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());

        final GoogleDriveDataStore dataStore = new GoogleDriveDataStore() {
            @Override
            protected String getFileContents(final GSuiteClient client, final File file, final boolean ignoreError) {
                return "";
            }

            @Override
            protected List<String> getFilePermissions(final Map<String, Object> configMap, final DataStoreParams paramMap,
                    final GSuiteClient client, final File file) {
                return Arrays.asList("1owner@example.com");
            }
        };

        for (final RuntimeException failure : List.of(new IllegalStateException("rejected"),
                new CrawlingAccessException("not accessible"))) {
            failureUrls.clear();
            final List<LogEvent> warnings = captureWarnings(() -> dataStore.processFile(new DataConfig(), throwingCallback(failure),
                    configMap(), new DataStoreParams(), new HashMap<>(), Map.of("content", "SECRET-MARKER"), null, newFile()));

            assertEquals(1, warnings.size());
            assertEquals("Crawling Access Exception at : " + URL, warnings.get(0).getMessage().getFormattedMessage());
            assertSame(failure, warnings.get(0).getThrown());
            assertEquals(List.of(URL), failureUrls);
        }
    }

    private static List<LogEvent> captureWarnings(final Runnable action) {
        final List<LogEvent> events = new ArrayList<>();
        final Logger target = (Logger) LogManager.getLogger(GoogleDriveDataStore.class);
        final AbstractAppender appender = new AbstractAppender("FailedItemLogTest", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(final LogEvent event) {
                if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
                    events.add(event.toImmutable());
                }
            }
        };
        appender.start();
        target.addAppender(appender);
        try {
            action.run();
        } finally {
            target.removeAppender(appender);
            appender.stop();
        }
        return events;
    }

    private static Map<String, Object> configMap() {
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put(GoogleDriveDataStore.MAX_SIZE, Long.valueOf(10000000L));
        configMap.put(GoogleDriveDataStore.IGNORE_FOLDER, Boolean.TRUE);
        configMap.put(GoogleDriveDataStore.IGNORE_ERROR, Boolean.TRUE);
        configMap.put(GoogleDriveDataStore.SUPPORTED_MIMETYPES, new String[] { ".*" });
        return configMap;
    }

    private static File newFile() {
        final File file = new File();
        file.setId("abc123");
        file.setName("doc.txt");
        file.setMimeType("text/plain");
        file.setWebViewLink(URL);
        file.setSize(Long.valueOf(11L));
        return file;
    }

    private static IndexUpdateCallback throwingCallback(final RuntimeException failure) {
        return new IndexUpdateCallback() {
            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                throw failure;
            }

            @Override
            public long getExecuteTime() {
                return 0;
            }

            @Override
            public long getDocumentSize() {
                return 0;
            }

            @Override
            public void commit() {
                // no-op
            }
        };
    }
}
