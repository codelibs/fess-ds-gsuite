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

import org.codelibs.fess.crawler.extractor.ExtractorFactory;
import org.codelibs.fess.crawler.extractor.ExtractorBuilder;
import org.codelibs.fess.crawler.exception.ExtractException;
import org.codelibs.fess.crawler.entity.ExtractData;
import java.nio.charset.StandardCharsets;
import java.io.InputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.codelibs.fesen.opensearch.index.query.BoolQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.QueryBuilder;
import org.codelibs.fesen.opensearch.index.query.TermQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.WildcardQueryBuilder;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.FileTypeHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.mylasta.direction.FessConfig;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;

import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.services.drive.Drive;
import com.google.api.services.drive.model.Change;
import com.google.api.services.drive.model.File;
import com.google.api.services.drive.model.Permission;
import com.google.auth.oauth2.GoogleCredentials;

/**
 * Tests that an indexed document does not keep the roles of an earlier run when the permissions of
 * its file resolve to nothing or cannot be fetched.
 */
public class GoogleDriveStaleRoleTest extends UnitDsTestCase {

    private static final String URL = "https://docs.google.com/document/d/f1/edit";

    private final List<QueryBuilder> deleteQueries = new ArrayList<>();

    private final List<Map<String, Object>> stored = new ArrayList<>();

    private final List<String> failureUrls = new ArrayList<>();

    private DriveCrawlStateTest.CapturingState crawlState;

    private RuntimeException deleteFailure;

    private String crawlTarget = GoogleDriveDataStore.TARGET_LEGACY;

    private String startPageTokens = "{\"user:legacy\":\"T1\"}";

    private boolean fullWalkDue;

    /** Holds documents back until commit() is called, like the callback of a running Fess. */
    private boolean buffering;

    private final List<Map<String, Object>> buffer = new ArrayList<>();

    /** The order in which documents were sent, refreshed and deleted. */
    private final List<String> events = new ArrayList<>();

    /** The users whose clients called files.get. */
    private final List<String> fileReaders = new ArrayList<>();

    /** The number of the send after which the search engine is reported to have failed. */
    private int failingSend;

    /** The number of the content read which fails. */
    private int failingRead;

    private int reads;

    /** Reads the content through the extractor, not from the canned text. */
    private boolean extracting;

    /** Sets {@code ignore_error} for a crawl which reads the content through the extractor. */
    private boolean ignoreError;

    /** Why the failing content read failed. */
    private Exception readFailure;

    private GoogleDriveDataStore dataStore;

    /** Stops the crawl when a document is stored, once the listing has finished. */
    private CountDownLatch listed;

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    private void registerHelpers() {
        ComponentUtil.setFessConfig(new FessConfig.SimpleImpl() {
            private static final long serialVersionUID = 1L;

            @Override
            public String getRoleSearchUserPrefix() {
                return "1";
            }

            @Override
            public String getRoleSearchGroupPrefix() {
                return "2";
            }

            @Override
            public String getRoleSearchRolePrefix() {
                return "R";
            }

            @Override
            public String getRoleSearchDeniedPrefix() {
                return "D";
            }

            @Override
            public boolean isLdapIgnoreNetbiosName() {
                return false;
            }

            @Override
            public String getAppEncryptPropertyPattern() {
                return ".*password|.*key|.*token|.*secret";
            }

            @Override
            public String getIndexFieldUrl() {
                return "url";
            }

            @Override
            public String getIndexFieldConfigId() {
                return "config_id";
            }

            @Override
            public boolean isCrawlerIgnoreContentException() {
                return false;
            }
        });
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        ComponentUtil.register(new PermissionHelper() {
            {
                systemHelper = new SystemHelper();
            }
        }, "permissionHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                failureUrls.add(url);
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());
    }

    /** A client that yields a fixed change feed and reads permissions.list from the mock transport. */
    private static final class FeedClient extends GSuiteClient {

        private final List<Change> feed = new ArrayList<>();

        private final MockDriveTransport transport;

        /** The client of the only directory user. */
        private FeedClient userClient;

        private CountDownLatch listed;

        /** Downloads the content through the transport, not from the canned bytes. */
        private boolean downloading;

        FeedClient(final MockDriveTransport transport) {
            super(GSuiteClientApiTest.newFastRetryParams(), transport);
            this.transport = transport;
        }

        @Override
        protected GoogleCredentials createCredentials() {
            return null;
        }

        @Override
        protected HttpRequestInitializer createRequestInitializer(final GoogleCredentials googleCredentials) {
            return request -> {
                // no authentication: the transport is a mock
            };
        }

        @Override
        public InputStream getFileInputStream(final String id) {
            return downloading ? super.getFileInputStream(id) : new ByteArrayInputStream("broken".getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public String getStartPageToken(final String driveId) {
            return "T-NEW";
        }

        @Override
        public String getChanges(final String pageToken, final String driveId, final java.util.function.Consumer<Change> consumer) {
            // the feed of a shared drive is empty: only the user scope reports changes here
            if (driveId == null) {
                feed.forEach(consumer::accept);
                if (listed != null) {
                    listed.countDown();
                }
            }
            return "T-NEXT";
        }

        @Override
        public void getDrives(final java.util.function.Consumer<com.google.api.services.drive.model.Drive> consumer) {
            consumer.accept(new com.google.api.services.drive.model.Drive().setId("D9"));
        }

        @Override
        public List<String> listUsers(final String userQuery) {
            return List.of("user@example.com");
        }

        @Override
        public GSuiteClient forUser(final String userEmail) {
            return userClient;
        }

        @Override
        public void getFiles(final String q, final String corpora, final String spaces, final String fields,
                final java.util.function.Consumer<File> consumer) {
            feed.forEach(change -> consumer.accept(change.getFile()));
        }

        private void add(final File file) {
            feed.add(new Change().setFileId(file.getId()).setFile(file));
        }

        private void remove(final String id) {
            feed.add(new Change().setFileId(id).setRemoved(true));
        }

        private void trash(final File file) {
            add(file.setTrashed(true));
        }

        private void queueError(final int status, final String reason) {
            transport.queue(status, "application/json; charset=UTF-8",
                    "{\"error\":{\"code\":" + status + ",\"errors\":[{\"reason\":\"" + reason + "\"}],\"message\":\"" + reason + "\"}}");
        }
    }

    /** A client that lists the drives and the files through the mock transport. */
    private static final class ListingClient extends GSuiteClient {

        private final MockDriveTransport transport;

        private List<String> userNames = List.of("a@example.com", "b@example.com");

        private String userName;

        /** Shared with the clients of the users. */
        private List<String> fileReaders;

        ListingClient(final MockDriveTransport transport) {
            super(GSuiteClientApiTest.newFastRetryParams(), transport);
            this.transport = transport;
        }

        @Override
        protected Drive.Files.Get newFileGetRequest(final String id) throws IOException {
            if (fileReaders != null) {
                fileReaders.add(userName);
            }
            return super.newFileGetRequest(id);
        }

        @Override
        protected GoogleCredentials createCredentials() {
            return null;
        }

        @Override
        protected HttpRequestInitializer createRequestInitializer(final GoogleCredentials googleCredentials) {
            return request -> {
                // no authentication: the transport is a mock
            };
        }

        @Override
        public List<String> listUsers(final String userQuery) {
            return userNames;
        }

        @Override
        public GSuiteClient forUser(final String userEmail) {
            final ListingClient userClient = new ListingClient(transport);
            userClient.setFailureHandler(failureHandler);
            userClient.userName = userEmail;
            userClient.fileReaders = fileReaders;
            return userClient;
        }

        private void queueError(final int status, final String reason) {
            transport.queue(status, "application/json; charset=UTF-8",
                    "{\"error\":{\"code\":" + status + ",\"errors\":[{\"reason\":\"" + reason + "\"}],\"message\":\"" + reason + "\"}}");
        }

        /** The request and its two retries. */
        private void queueServerError() {
            queueError(500, "backendError");
            queueError(500, "backendError");
            queueError(500, "backendError");
        }

        private void queueToken() {
            transport.queueJson("{\"startPageToken\":\"T-NEW\"}");
        }

        private void queueChanges(final String... changes) {
            transport.queueJson("{\"changes\":[" + String.join(",", changes) + "],\"newStartPageToken\":\"T-NEXT\"}");
        }

        private void queueRemoval(final String id) {
            transport.queueJson("{\"changes\":[{\"fileId\":\"" + id + "\",\"removed\":true}],\"newStartPageToken\":\"T-NEXT\"}");
        }

        private void queueDrives() {
            transport.queueJson("{\"drives\":[{\"id\":\"D1\"},{\"id\":\"D2\"}]}");
        }

        /** A page of files.list holding one file that a user can read. */
        private void queueFiles(final String id, final String more) {
            transport.queueJson("{" + more + "\"files\":[{\"id\":\"" + id + "\",\"name\":\"" + id + ".txt\",\"mimeType\":\"text/plain\","
                    + "\"size\":\"11\",\"permissions\":[{\"type\":\"user\",\"emailAddress\":\"a@example.com\"}]}]}");
        }
    }

    private static File newFile(final String id) {
        return new File().setId(id)
                .setName(id + ".txt")
                .setMimeType("text/plain")
                .setWebViewLink("https://docs.google.com/document/d/" + id + "/edit")
                .setSize(Long.valueOf(11L));
    }

    private static File newSharedFile(final String id) {
        return newFile(id).setPermissions(List.of(new Permission().setType("user").setEmailAddress("a@example.com")));
    }

    private GoogleDriveDataStore newDataStore() {
        return new GoogleDriveDataStore() {
            @Override
            protected long deleteDocumentByQuery(final QueryBuilder queryBuilder) {
                if (deleteFailure != null) {
                    throw deleteFailure;
                }
                deleteQueries.add(queryBuilder);
                events.add("delete");
                return 1L;
            }

            @Override
            protected void refreshDocuments() {
                events.add("refresh");
            }

            @Override
            protected DriveCrawlState newCrawlState(final DataConfig dataConfig) {
                crawlState = new DriveCrawlStateTest.CapturingState(dataConfig);
                return crawlState;
            }

            @Override
            protected String getFileContents(final GSuiteClient client, final File file, final boolean ignoreError) {
                if (extracting) {
                    return super.getFileContents(client, file, ignoreError);
                }
                if (++reads == failingRead) {
                    throw new CrawlingAccessException("Failed to export " + file.getId(), readFailure);
                }
                return "hello world";
            }

            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                if ("roles".equals(template)) {
                    return ((Map<?, ?>) resultMap.get("file")).get("roles");
                }
                return template;
            }
        };
    }

    private void crawl(final GSuiteClient client, final boolean incremental, final String defaultPermissions) {
        final DataConfig dataConfig = new DataConfig();
        dataConfig.setId("1");
        final DataStoreParams paramMap = GSuiteClientApiTest.newFastRetryParams();
        if (defaultPermissions != null) {
            paramMap.put(GoogleDriveDataStore.DEFAULT_PERMISSIONS, defaultPermissions);
        }
        paramMap.put(GoogleDriveDataStore.CRAWL_TARGET, crawlTarget);
        if (incremental) {
            dataConfig.setHandlerParameter("incremental=true\nstart_page_tokens=" + startPageTokens + "\n" + DriveCrawlState.CRAWL_SIGNATURE
                    + "=" + new GoogleDriveDataStore().buildCrawlSignature(paramMap) + "\n" + DriveCrawlState.LAST_FULL_WALK + "="
                    + (fullWalkDue ? 0L : System.currentTimeMillis()));
        }
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put(GoogleDriveDataStore.CRAWL_TARGET, crawlTarget);
        configMap.put(GoogleDriveDataStore.MAX_SIZE, Long.valueOf(10000000L));
        configMap.put(GoogleDriveDataStore.IGNORE_FOLDER, Boolean.TRUE);
        configMap.put(GoogleDriveDataStore.IGNORE_ERROR, Boolean.valueOf(!extracting || ignoreError));
        configMap.put(GoogleDriveDataStore.SUPPORTED_MIMETYPES, new String[] { ".*" });
        configMap.put(GoogleDriveDataStore.PERMISSION_RESOLVERS, new ConcurrentHashMap<GSuiteClient, DrivePermissionResolver>());
        final IndexUpdateCallback callback = new IndexUpdateCallback() {
            @Override
            public void store(final DataStoreParams params, final Map<String, Object> dataMap) {
                (buffering ? buffer : stored).add(dataMap);
                if (listed != null) {
                    try {
                        listed.await(10, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    dataStore.stop();
                }
            }

            @Override
            public Throwable getFailure(final String configId) {
                return failingSend > 0 && events.stream().filter("send"::equals).count() >= failingSend
                        ? new IllegalStateException("the search engine is down")
                        : null;
            }

            @Override
            public long getDocumentSize() {
                return 0L;
            }

            @Override
            public long getExecuteTime() {
                return 0L;
            }

            @Override
            public void commit() {
                if (!buffer.isEmpty()) {
                    stored.addAll(buffer);
                    buffer.clear();
                    events.add("send");
                }
            }
        };
        dataStore = newDataStore();
        dataStore.storeFiles(dataConfig, callback, configMap, paramMap, Map.of("url", "url", "role", "roles"), new HashMap<>(), client);
    }

    private void crawlAndExpectFailure(final GSuiteClient client, final boolean incremental, final String defaultPermissions) {
        org.junit.jupiter.api.Assertions.assertThrows(DataStoreException.class, () -> crawl(client, incremental, defaultPermissions));
    }

    private void assertDeleted(final String url) {
        assertEquals(1, deleteQueries.size());
        final BoolQueryBuilder query = (BoolQueryBuilder) deleteQueries.get(0);
        assertEquals(2, query.filter().size());
        final TermQueryBuilder configIdFilter = (TermQueryBuilder) query.filter().get(0);
        assertEquals("config_id", configIdFilter.fieldName());
        assertEquals("D1", configIdFilter.value());
        final TermQueryBuilder urlFilter = (TermQueryBuilder) query.filter().get(1);
        assertEquals("url", urlFilter.fieldName());
        assertEquals(url, urlFilter.value());
    }

    private void assertTokensSaved() {
        assertEquals(1, crawlState.updates.get());
    }

    /** The next run has to read the same changes again. */
    private void assertTokensHeld() {
        assertEquals(0, crawlState.updates.get());
    }

    /** A delete query matches only what was sent and refreshed, so the documents of the run go out first. */
    @Test
    public void test_fileChangedAndThenRemovedIsSentBeforeItIsDeleted() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newSharedFile("f1"));
            client.remove("f1");

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete"), events);
        }
    }

    /** The last report of a scope counts. */
    @Test
    public void test_fileRemovedAndThenChangedIsKept() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.remove("f1");
            client.add(newSharedFile("f1"));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh"), events);
            assertEquals(List.of(), client.transport.getRequestedUrls());
            assertTokensSaved();
        }
    }

    /** The second version is skipped as a duplicate, so the file is read once more. */
    @Test
    public void test_fileRemovedAfterItsChangeAndChangedAgainIsReadAgain() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = changedRemovedAndChanged()) {
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "send"), events);
            assertTokensSaved();
        }
    }

    /** A listing by another user is no different from a second change: it would be skipped as a duplicate. */
    @Test
    public void test_fileRemovedAfterItsChangeAndListedByAnotherUserIsReadAgain() {
        registerHelpers();
        buffering = true;
        crawlTarget = GoogleDriveDataStore.TARGET_USERS;
        startPageTokens = "{\"user:a@example.com\":\"T1\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueChanges(change("f1", permissions("a@example.com")), removal("f1"));
            client.queueToken();
            client.queueFiles("f1", "");
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "send"), events);
            assertTokensSaved();
        }
    }

    /** The first version was read before the second user lost access, and would keep that user's role. */
    @Test
    public void test_fileTakenBackFromAUserIsReadAgainWithoutTheirRole() {
        registerHelpers();
        buffering = true;
        try (ListingClient client = twoUsers()) {
            client.queueChanges(change("f1", permissions("a@example.com", "b@example.com")));
            client.queueChanges(removal("f1"));
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "send"), events);
            assertEquals(List.of("1a@example.com", "1b@example.com"), rolesOf(0));
            assertEquals(List.of("1a@example.com"), rolesOf(1));
            // a listing without webViewLink would have indexed another URL, so the earlier one goes by the file ID
            assertEquals("*f1*", ((WildcardQueryBuilder) ((BoolQueryBuilder) deleteQueries.get(0)).filter().get(1)).value());
            assertTokensSaved();
        }
    }

    /** A user who only views a file is not told its permissions, so the listing users stand for them. */
    @Test
    public void test_viewerTakenBackIsNotARoleOfTheNewVersion() {
        registerHelpers();
        buffering = true;
        try (ListingClient client = twoUsers()) {
            client.queueChanges(change("f1", owner("o@example.com")));
            client.queueChanges(change("f1", owner("o@example.com")), removal("f1"));
            client.transport.queueJson(fileJson("f1", owner("o@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "send"), events);
            assertEquals(List.of("1a@example.com", "1b@example.com", "1o@example.com"), rolesOf(0));
            assertEquals(List.of("1a@example.com", "1o@example.com"), rolesOf(1));
        }
    }

    @Test
    public void test_fileIsReadAgainByAUserWhoIsToldItsPermissions() {
        registerHelpers();
        buffering = true;
        try (ListingClient client = twoUsers()) {
            client.userNames = List.of("a@example.com", "b@example.com", "c@example.com");
            client.fileReaders = fileReaders;
            startPageTokens = "{\"user:a@example.com\":\"T1\",\"user:b@example.com\":\"T1\",\"user:c@example.com\":\"T1\"}";
            client.queueChanges(change("f1", owner("o@example.com")));
            client.queueChanges(change("f1", permissions("a@example.com", "b@example.com", "c@example.com")));
            client.queueChanges(removal("f1"));
            client.transport.queueJson(fileJson("f1", permissions("a@example.com", "b@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("b@example.com"), fileReaders);
            assertEquals(List.of("1a@example.com", "1b@example.com"), rolesOf(stored.size() - 1));
        }
    }

    @Test
    public void test_refusedRereadRemovesTheDocument() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = changedRemovedAndChanged()) {
            client.queueError(404, "notFound");

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "delete"), events);
            assertTrue(failureUrls.isEmpty());
            assertTokensSaved();
        }
    }

    @Test
    public void test_failedRereadRemovesTheDocumentAndIsReadInTheNextRun() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = changedRemovedAndChanged()) {
            client.queueError(500, "backendError");
            client.queueError(500, "backendError");
            client.queueError(500, "backendError");

            crawlAndExpectFailure(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "delete"), events);
            assertEquals(List.of("https://drive.google.com/open?id=f1"), failureUrls);
            assertTokensHeld();
        }
    }

    @Test
    public void test_fileFoundInTheTrashWhenReadAgainIsRemoved() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = changedRemovedAndChanged()) {
            client.transport.queueJson(fileJson("f1", permissions("a@example.com") + ",\"trashed\":true"));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "delete"), events);
            assertEquals(1, stored.size());
            assertTokensSaved();
        }
    }

    @Test
    public void test_fileNotIndexedWhenReadAgainIsRemoved() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = changedRemovedAndChanged()) {
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")).replace("\"11\"", "\"20000000\""));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "delete"), events);
            assertEquals(1, stored.size());
            assertTokensHeld();
        }
    }

    /** The earlier document is gone by then, so the next run has to read the file again. */
    @Test
    public void test_failedExportOfTheNewVersionIsReadInTheNextRun() {
        registerHelpers();
        buffering = true;
        failingRead = 2;
        try (FeedClient client = changedRemovedAndChanged()) {
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "delete"), events);
            assertEquals(1, failureUrls.size());
            assertTokensHeld();
        }
    }

    @Test
    public void test_fileRefusedToOneUserIsReadByAnother() {
        registerHelpers();
        buffering = true;
        try (ListingClient client = twoUsers()) {
            client.userNames = List.of("a@example.com", "b@example.com", "c@example.com");
            client.fileReaders = fileReaders;
            startPageTokens = "{\"user:a@example.com\":\"T1\",\"user:b@example.com\":\"T1\",\"user:c@example.com\":\"T1\"}";
            client.queueChanges(change("f1", permissions("a@example.com", "b@example.com", "c@example.com")));
            client.queueChanges(removal("f1"));
            client.queueChanges(change("f1", permissions("c@example.com")));
            client.queueError(404, "notFound");
            client.transport.queueJson(fileJson("f1", permissions("c@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("a@example.com", "c@example.com"), fileReaders);
            assertEquals(List.of("1c@example.com"), rolesOf(stored.size() - 1));
            assertTokensSaved();
        }
    }

    /** The drive permissions read before the removal are not used again. */
    @Test
    public void test_drivePermissionsAreListedAgainForTheNewVersion() {
        registerHelpers();
        buffering = true;
        final String drive = ",\"driveId\":\"D9\",\"parents\":[\"D9\"]";
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            final File file = newFile("f1").setDriveId("D9").setParents(List.of("D9"));
            client.add(file);
            client.remove("f1");
            client.add(file);
            client.transport.queueJson("{" + permissions("a@example.com", "b@example.com").substring(1) + "}");
            client.transport.queueJson(fileJson("f1", drive));
            client.transport.queueJson("{" + permissions("a@example.com").substring(1) + "}");

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "send"), events);
            assertEquals(List.of("1a@example.com", "1b@example.com"), rolesOf(0));
            assertEquals(List.of("1a@example.com"), rolesOf(1));
        }
    }

    @Test
    public void test_dueFullWalkReadsAgainAFileTakenBackFromALaterUser() {
        registerHelpers();
        buffering = true;
        fullWalkDue = true;
        try (ListingClient client = twoUsers()) {
            client.queueToken();
            client.queueChanges();
            client.queueFiles("f1", "");
            client.queueToken();
            client.queueRemoval("f1");
            client.transport.queueJson("{\"files\":[]}");
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "send"), events);
            assertTokensSaved();
        }
    }

    @Test
    public void test_failedSendOfTheNewVersionRemovesTheDocument() {
        registerHelpers();
        buffering = true;
        failingSend = 2;
        try (FeedClient client = changedRemovedAndChanged()) {
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete", "send", "delete"), events);
            assertTokensHeld();
        }
    }

    @Test
    public void test_stoppedCrawlRemovesTheDocumentWithoutReadingIt() {
        registerHelpers();
        buffering = true;
        listed = new CountDownLatch(1);
        try (FeedClient client = changedRemovedAndChanged()) {
            client.listed = listed;

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete"), events);
            assertEquals(List.of(), client.transport.getRequestedUrls());
            assertTokensHeld();
        }
    }

    private FeedClient changedRemovedAndChanged() {
        final FeedClient client = new FeedClient(new MockDriveTransport());
        client.add(newSharedFile("f1"));
        client.remove("f1");
        client.add(newSharedFile("f1"));
        return client;
    }

    /** Two users with a change feed each. */
    private ListingClient twoUsers() {
        crawlTarget = GoogleDriveDataStore.TARGET_USERS;
        startPageTokens = "{\"user:a@example.com\":\"T1\",\"user:b@example.com\":\"T1\"}";
        return new ListingClient(new MockDriveTransport());
    }

    private List<String> rolesOf(final int index) {
        return ((List<?>) stored.get(index).get("role")).stream().map(String::valueOf).sorted().toList();
    }

    private static String fileJson(final String id, final String more) {
        return "{\"id\":\"" + id + "\",\"name\":\"" + id + ".txt\",\"mimeType\":\"text/plain\",\"size\":\"11\","
                + "\"webViewLink\":\"https://docs.google.com/document/d/" + id + "/edit\"" + more + "}";
    }

    private static String permissions(final String... emails) {
        return ",\"permissions\":["
                + Stream.of(emails).map(email -> "{\"type\":\"user\",\"emailAddress\":\"" + email + "\"}").collect(Collectors.joining(","))
                + "]";
    }

    private static String owner(final String email) {
        return ",\"owners\":[{\"emailAddress\":\"" + email + "\"}]";
    }

    private static String change(final String id, final String more) {
        return "{\"fileId\":\"" + id + "\",\"file\":" + fileJson(id, more) + "}";
    }

    private static String removal(final String id) {
        return "{\"fileId\":\"" + id + "\",\"removed\":true}";
    }

    /** A successful run would delete the earlier document of a file which was not stored again. */
    @Test
    public void test_contentWhichCannotBeReadForNowFailsTheRun() {
        registerHelpers();
        failingRead = 1;
        readFailure = new IOException("Connection reset");
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newSharedFile("f1"));

            crawlAndExpectFailure(client, false, null);

            assertEquals(List.of(URL), failureUrls);
            assertEquals(0, deleteQueries.size());
        }
    }

    /** The next run has to read the file again. */
    @Test
    public void test_contentWhichCannotBeReadForNowHoldsTheTokens() {
        registerHelpers();
        failingRead = 1;
        readFailure = new IOException("Connection reset");
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newSharedFile("f1"));

            crawlAndExpectFailure(client, true, null);

            assertTokensHeld();
        }
    }

    /** A broken file stays broken, so it must not fail every run. */
    @Test
    public void test_fileWhoseTextCannotBeExtractedDoesNotFailTheRun() {
        registerHelpers();
        extracting = true;
        ComponentUtil.register(new ExtractorFactory() {
            @Override
            public ExtractorBuilder builder(final InputStream in, final Map<String, String> params) {
                return new ExtractorBuilder(null, in, params) {
                    @Override
                    public ExtractData extract() {
                        throw new ExtractException("Failed to extract data.", new IOException("broken file"));
                    }
                };
            }
        }, "extractorFactory");
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newSharedFile("f1"));

            crawl(client, false, null);

            assertEquals(List.of(URL), failureUrls);
            assertEquals(0, stored.size());
        }
    }

    /** Empty content would replace the indexed one, so {@code ignore_error} does not cover this download. */
    @Test
    public void test_downloadWhichFailsForNowIsNotStoredAsEmptyContent() {
        registerHelpers();
        extracting = true;
        ignoreError = true;
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.downloading = true;
            client.add(newSharedFile("f1"));
            // the request and its two retries
            client.queueError(500, "backendError");
            client.queueError(500, "backendError");
            client.queueError(500, "backendError");

            crawlAndExpectFailure(client, true, null);

            assertEquals(0, stored.size());
            assertEquals(List.of(URL), failureUrls);
            assertEquals(0, deleteQueries.size());
            assertTokensHeld();
        }
    }

    /** Drive refuses with a {@code 403} when a file was downloaded too often, until its quota is renewed. */
    @Test
    public void test_downloadOverItsQuotaIsNotStoredAsEmptyContent() {
        registerHelpers();
        extracting = true;
        ignoreError = true;
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.downloading = true;
            client.add(newSharedFile("f1"));
            client.queueError(403, "downloadQuotaExceeded");

            crawlAndExpectFailure(client, true, null);

            assertEquals(0, stored.size());
            assertEquals(List.of(URL), failureUrls);
            assertTokensHeld();
        }
    }

    /** A refused download stays refused: the file is indexed without its content, as before. */
    @Test
    public void test_refusedDownloadIsStoredWithoutContent() {
        registerHelpers();
        extracting = true;
        ignoreError = true;
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.downloading = true;
            client.add(newSharedFile("f1"));
            client.queueError(403, "cannotDownloadFile");

            crawl(client, true, null);

            assertEquals(1, stored.size());
            assertTrue(failureUrls.isEmpty());
            assertTokensSaved();
        }
    }

    /** A full walk lists the trash too: there is nothing to read again for such an entry. */
    @Test
    public void test_trashedFileInAListingDoesNotHoldTheTokens() {
        registerHelpers();
        buffering = true;
        crawlTarget = GoogleDriveDataStore.TARGET_USERS;
        startPageTokens = "{\"user:a@example.com\":\"T1\"}";
        final String file = "\"id\":\"f1\",\"name\":\"f1.txt\",\"mimeType\":\"text/plain\",\"size\":\"11\","
                + "\"permissions\":[{\"type\":\"user\",\"emailAddress\":\"a@example.com\"}]";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.transport.queueJson("{\"changes\":[{\"fileId\":\"f1\",\"file\":{" + file + "}},{\"fileId\":\"f1\",\"file\":{" + file
                    + ",\"trashed\":true}}],\"newStartPageToken\":\"T-NEXT\"}");
            client.queueToken();
            client.transport.queueJson("{\"files\":[{" + file + ",\"trashed\":true}]}");

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete"), events);
            assertTokensSaved();
        }
    }

    @Test
    public void test_fileChangedAndThenTrashedIsSentBeforeItIsDeleted() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newSharedFile("f1"));
            client.trash(newSharedFile("f1"));

            crawl(client, true, null);

            assertEquals(List.of("send", "refresh", "delete"), events);
        }
    }

    @Test
    public void test_fileTrashedAndThenRestoredIsKept() {
        registerHelpers();
        buffering = true;
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.trash(newSharedFile("f1"));
            client.add(newSharedFile("f1"));

            crawl(client, true, null);

            assertEquals(List.of("delete", "send"), events);
        }
    }

    @Test
    public void test_changedFileWithoutReadersIsRemovedFromTheIndex() {
        registerHelpers();
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newFile("f1"));

            crawl(client, true, null);

            assertDeleted(URL);
            assertTrue(stored.isEmpty());
            assertTrue(failureUrls.isEmpty());
            assertTokensSaved();
        }
    }

    /** Another data config may index the same URL, and its document is not for this crawl to delete. */
    @Test
    public void test_trashedFileIsDeletedFromThisDataConfigOnly() {
        registerHelpers();
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newFile("f1").setTrashed(Boolean.TRUE));

            crawl(client, true, null);

            assertDeleted(URL);
            assertTokensSaved();
        }
    }

    /** The change would not be reported again once the token moved past it. */
    @Test
    public void test_failedDeletionOfATrashedFileHoldsTheTokens() {
        registerHelpers();
        deleteFailure = new IllegalStateException("search engine is down");
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newFile("f1").setTrashed(Boolean.TRUE));

            crawl(client, true, null);

            assertTokensHeld();
        }
    }

    /** A removed change names the file only, and it would not be reported again either. */
    @Test
    public void test_failedDeletionOfARemovedFileHoldsTheTokens() {
        registerHelpers();
        deleteFailure = new IllegalStateException("search engine is down");
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.feed.add(new Change().setFileId("f1").setRemoved(Boolean.TRUE));

            crawl(client, true, null);

            assertTokensHeld();
        }
    }

    /** The stale document sweep keeps documents that have not expired yet, so a full crawl deletes too. */
    @Test
    public void test_fullCrawlRemovesTheDocumentOfAFileWithoutReaders() {
        registerHelpers();
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newFile("f1"));

            crawl(client, false, null);

            assertDeleted(URL);
            assertTrue(stored.isEmpty());
        }
    }

    @Test
    public void test_defaultPermissionsKeepTheDocument() {
        registerHelpers();
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newFile("f1"));

            crawl(client, true, "{role}guest");

            assertTrue(deleteQueries.isEmpty());
            assertEquals(1, stored.size());
            assertTokensSaved();
        }
    }

    /** A drive ACL that could not be fetched is not an empty one, so default_permissions must not replace it. */
    @Test
    public void test_transientDriveAclFailureNeitherDeletesNorForgets() {
        registerHelpers();
        final MockDriveTransport transport = new MockDriveTransport();
        try (FeedClient client = new FeedClient(transport)) {
            client.queueError(500, "backendError");
            client.queueError(500, "backendError");
            client.queueError(500, "backendError");
            client.add(newFile("f1").setDriveId("D9").setParents(List.of("D9")));
            client.add(newFile("f2").setDriveId("D9").setParents(List.of("D9")));

            crawlAndExpectFailure(client, true, "{role}guest");

            assertTrue(deleteQueries.isEmpty());
            assertTrue(stored.isEmpty());
            assertEquals(2, failureUrls.size());
            assertEquals("the failure is remembered for the drive", 3, transport.getRequestedUrls().size());
            assertTokensHeld();
        }
    }

    /** A user who is not a domain administrator is refused too, so a refusal does not prove anything. */
    @Test
    public void test_refusedDriveAclKeepsTheDocument() {
        registerHelpers();
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.queueError(403, "insufficientFilePermissions");
            client.add(newFile("f1").setDriveId("D9").setParents(List.of("D9")));
            client.add(newFile("f2").setDriveId("D9").setParents(List.of("D9")));

            crawl(client, true, null);

            assertTrue(deleteQueries.isEmpty());
            assertTrue(stored.isEmpty());
            assertTrue(failureUrls.isEmpty());
            assertTokensSaved();
        }
    }

    @Test
    public void test_emptyDriveAclRemovesTheDocument() {
        registerHelpers();
        final MockDriveTransport transport = new MockDriveTransport();
        try (FeedClient client = new FeedClient(transport)) {
            transport.queueJson("{\"permissions\":[]}");
            client.add(newFile("f1").setDriveId("D9").setParents(List.of("D9")));

            crawl(client, true, null);

            assertDeleted(URL);
            assertTokensSaved();
        }
    }

    /** The administrator indexed the document; a change that only a user feed reports must not remove it. */
    @Test
    public void test_userViewOfASharedDriveFileKeepsTheDocument() {
        registerHelpers();
        crawlTarget = GoogleDriveDataStore.TARGET_BOTH;
        startPageTokens = "{\"drive:D9\":\"T1\",\"user:user@example.com\":\"T1\"}";
        try (FeedClient client = new FeedClient(new MockDriveTransport());
                FeedClient userClient = new FeedClient(new MockDriveTransport())) {
            client.userClient = userClient;
            userClient.queueError(403, "insufficientFilePermissions");
            userClient.add(newFile("f1").setDriveId("D9").setParents(List.of("D9")));

            crawl(client, true, null);

            assertEquals("the ACL was asked for with the user client", 1, userClient.transport.getRequestedUrls().size());
            assertTrue(deleteQueries.isEmpty());
            assertTrue(stored.isEmpty());
            assertTokensSaved();
        }
    }

    /** A 403 that Drive did not write, such as one from a proxy, is not a refusal. */
    @Test
    public void test_nonJsonForbiddenIsNotARefusal() {
        registerHelpers();
        final MockDriveTransport transport = new MockDriveTransport();
        try (FeedClient client = new FeedClient(transport)) {
            transport.queue(403, "text/html", "<html>Forbidden</html>");
            client.add(newFile("f1").setHasAugmentedPermissions(Boolean.TRUE));

            crawlAndExpectFailure(client, true, null);

            assertTrue(deleteQueries.isEmpty());
            assertEquals(List.of(URL), failureUrls);
            assertTokensHeld();
        }
    }

    @Test
    public void test_exhaustedQuotaIsNotARefusal() {
        registerHelpers();
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.queueError(403, "dailyLimitExceeded");
            client.add(newFile("f1").setDriveId("D9").setParents(List.of("D9")));

            crawlAndExpectFailure(client, true, null);

            assertTrue(deleteQueries.isEmpty());
            assertEquals(1, failureUrls.size());
            assertTokensHeld();
        }
    }

    @Test
    public void test_transientFilePermissionFailureNeitherDeletesNorForgets() {
        registerHelpers();
        final MockDriveTransport transport = new MockDriveTransport();
        try (FeedClient client = new FeedClient(transport)) {
            client.queueError(401, "authError");
            client.add(newFile("f1").setHasAugmentedPermissions(Boolean.TRUE));

            crawlAndExpectFailure(client, true, null);

            assertTrue(deleteQueries.isEmpty());
            assertTrue(stored.isEmpty());
            assertEquals(List.of(URL), failureUrls);
            assertTokensHeld();
        }
    }

    @Test
    public void test_refusedFilePermissionsRemoveTheDocument() {
        registerHelpers();
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.queueError(404, "notFound");
            client.add(newFile("f1").setHasAugmentedPermissions(Boolean.TRUE));

            crawl(client, true, null);

            assertDeleted(URL);
            assertTrue(stored.isEmpty());
            assertEquals(List.of(URL), failureUrls);
            assertTokensSaved();
        }
    }

    @Test
    public void test_failedDeletionIsReadAgain() {
        registerHelpers();
        deleteFailure = new IllegalStateException("search engine is down");
        try (FeedClient client = new FeedClient(new MockDriveTransport())) {
            client.add(newFile("f1"));

            crawl(client, true, null);

            assertTokensHeld();
        }
    }

    /** D9/locked is a restricted folder, and its parents cannot be read. */
    @Test
    public void test_transientFolderFailureNeitherIndexesNorForgets() {
        for (final boolean incremental : new boolean[] { true, false }) {
            registerHelpers();
            resetRecords();
            final MockDriveTransport transport = new MockDriveTransport();
            try (FeedClient client = new FeedClient(transport)) {
                client.queueError(500, "backendError");
                client.queueError(500, "backendError");
                client.queueError(500, "backendError");
                client.add(newFile("f1").setDriveId("D9").setParents(List.of("locked")));
                client.add(newFile("f2").setDriveId("D9").setParents(List.of("locked")));

                crawlAndExpectFailure(client, incremental, "{role}guest");

                assertTrue(deleteQueries.isEmpty());
                assertTrue(stored.isEmpty());
                assertEquals(2, failureUrls.size());
                assertEquals("neither a retry per file nor the drive ACL", 3, transport.getRequestedUrls().size());
                if (incremental) {
                    assertTokensHeld();
                }
            }
        }
    }

    /** The document indexed earlier may carry the roles of the whole drive. */
    @Test
    public void test_refusedFolderPermissionsRemoveTheDocument() {
        for (final boolean incremental : new boolean[] { true, false }) {
            registerHelpers();
            resetRecords();
            final MockDriveTransport transport = new MockDriveTransport();
            try (FeedClient client = new FeedClient(transport)) {
                transport.queueJson("{\"id\":\"locked\",\"parents\":[\"D9\"],\"inheritedPermissionsDisabled\":true}");
                client.queueError(403, "insufficientFilePermissions");
                client.add(newFile("f1").setDriveId("D9").setParents(List.of("locked")));

                crawl(client, incremental, "{role}guest");

                assertDeleted(URL);
                assertTrue(stored.isEmpty());
                if (incremental) {
                    assertTokensSaved();
                }
            }
        }
    }

    /** A file shared with someone who is not a member of the drive: Drive shows it no parent. */
    @Test
    public void test_invisibleParentLeavesTheFileToDefaultPermissions() {
        for (final boolean incremental : new boolean[] { true, false }) {
            registerHelpers();
            resetRecords();
            final MockDriveTransport transport = new MockDriveTransport();
            try (FeedClient client = new FeedClient(transport)) {
                transport.queueJson("{\"id\":\"f1\"}");
                client.add(newFile("f1").setDriveId("D9"));

                crawl(client, incremental, "{role}guest");

                assertTrue(deleteQueries.isEmpty());
                assertEquals(1, stored.size());
                assertTrue(failureUrls.isEmpty());
                if (incremental) {
                    assertTokensSaved();
                }
            }
        }
    }

    /** The drive ACL refused for another file says nothing about this one, whose document may carry that ACL. */
    @Test
    public void test_invisibleParentWithoutDefaultPermissionsRemovesTheDocument() {
        for (final boolean incremental : new boolean[] { true, false }) {
            registerHelpers();
            resetRecords();
            final MockDriveTransport transport = new MockDriveTransport();
            try (FeedClient client = new FeedClient(transport)) {
                client.queueError(403, "insufficientFilePermissions");
                transport.queueJson("{\"id\":\"f1\"}");
                client.add(newFile("f2").setDriveId("D9").setParents(List.of("D9")));
                client.add(newFile("f1").setDriveId("D9"));

                crawl(client, incremental, null);

                assertDeleted(URL);
                assertTrue(stored.isEmpty());
                assertTrue(failureUrls.isEmpty());
                if (incremental) {
                    assertTokensSaved();
                }
            }
        }
    }

    /** Returning normally would let Fess delete the documents of the files that were not listed. */
    @Test
    public void test_failedListingFailsTheRunAndDropsTheToken() {
        for (final boolean incremental : new boolean[] { true, false }) {
            for (final boolean laterPage : new boolean[] { true, false }) {
                registerHelpers();
                resetRecords();
                startPageTokens = "{}";
                try (ListingClient client = new ListingClient(new MockDriveTransport())) {
                    if (incremental) {
                        client.queueToken();
                    }
                    if (laterPage) {
                        client.queueFiles("f1", "\"nextPageToken\":\"p2\",");
                    }
                    client.queueServerError();

                    crawlAndExpectFailure(client, incremental, null);

                    assertEquals("what was listed is indexed", laterPage ? 1 : 0, stored.size());
                    assertEquals(1, failureUrls.size());
                    if (incremental) {
                        assertNull(crawlState.getToken("user:legacy"));
                    }
                }
            }
        }
    }

    /** A drive that cannot be listed must not keep the other drives from advancing their tokens. */
    @Test
    public void test_failedSharedDriveDropsItsOwnTokenOnly() {
        registerHelpers();
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D2\":\"T1\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueServerError();
            client.queueChanges();

            crawlAndExpectFailure(client, true, null);

            assertNull(crawlState.getToken("drive:D1"));
            assertEquals("T-NEXT", crawlState.getToken("drive:D2"));
            assertTokensSaved();
        }
    }

    /** No listing reports a deletion, so the changes since the old token must be read again. */
    @Test
    public void test_failedFeedAndFailedListingKeepTheOldToken() {
        registerHelpers();
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D1\":\"T1\",\"drive:D2\":\"T1\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueServerError();
            client.queueToken();
            client.queueServerError();
            client.queueChanges();

            crawlAndExpectFailure(client, true, null);

            assertEquals("T1", crawlState.getToken("drive:D1"));
            assertEquals("T-NEXT", crawlState.getToken("drive:D2"));
        }
    }

    @Test
    public void test_failedFeedAndRefusedListingKeepTheOldToken() {
        registerHelpers();
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D1\":\"T1\",\"drive:D2\":\"T1\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueError(404, "notFound");
            client.queueError(404, "notFound");
            client.queueError(404, "notFound");
            client.queueChanges();

            crawl(client, true, null);

            assertEquals("T1", crawlState.getToken("drive:D1"));
            assertEquals("T-NEXT", crawlState.getToken("drive:D2"));
        }
    }

    @Test
    public void test_failedFeedWithoutANewStartPageTokenKeepsTheOldToken() {
        registerHelpers();
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueServerError();
            client.queueServerError();
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertEquals(1, stored.size());
            assertEquals("T1", crawlState.getToken("user:legacy"));
        }
    }

    /** No listing reports a deletion, so a due walk must not drop the tokens without reading the removals. */
    @Test
    public void test_dueFullWalkAppliesTheRemovalsFirst() {
        registerHelpers();
        fullWalkDue = true;
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueRemoval("f2");
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertEquals(1, deleteQueries.size());
            assertEquals(1, stored.size());
            assertEquals("T-NEW", crawlState.getToken("user:legacy"));
            assertTrue(client.transport.getRequestedUrls().get(1).contains("pageToken=T1"));
        }
    }

    /** Only removals are taken from the feed: the listing reads everything else. */
    @Test
    public void test_dueFullWalkTakesOnlyTheRemovalsFromTheFeed() {
        registerHelpers();
        fullWalkDue = true;
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.transport.queueJson("{\"changes\":[{\"fileId\":\"f9\",\"file\":{\"id\":\"f9\",\"mimeType\":\"text/plain\"}}],"
                    + "\"newStartPageToken\":\"T-NEXT\"}");
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertTrue(deleteQueries.isEmpty());
            assertEquals(1, stored.size());
        }
    }

    /** A new token would skip the removals that could not be read. */
    @Test
    public void test_dueFullWalkKeepsTheOldTokenWhenTheFeedCannotBeRead() {
        registerHelpers();
        fullWalkDue = true;
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueServerError();
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertEquals(1, stored.size());
            assertEquals("T1", crawlState.getToken("user:legacy"));
        }
    }

    @Test
    public void test_dueFullWalkGivesUpATokenDriveRejects() {
        for (final int status : new int[] { 400, 404, 410 }) {
            registerHelpers();
            resetRecords();
            fullWalkDue = true;
            try (ListingClient client = new ListingClient(new MockDriveTransport())) {
                client.queueToken();
                client.queueError(status, "invalid");
                client.queueFiles("f1", "");

                crawl(client, true, null);

                assertEquals("T-NEW", crawlState.getToken("user:legacy"));
            }
        }
    }

    /** The removals read are applied in the run, so a later run must not apply them again. */
    @Test
    public void test_dueFullWalkWithAFailedListingKeepsTheEndOfTheReadRemovals() {
        registerHelpers();
        fullWalkDue = true;
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueRemoval("f2");
            client.queueServerError();

            crawlAndExpectFailure(client, true, null);

            assertEquals(1, deleteQueries.size());
            assertNull("listed again by the next run", crawlState.getToken("user:legacy"));
            assertEquals("T-NEXT", crawlState.getRemovalToken("user:legacy"));
        }
    }

    /** A new token would skip the removals that could not be read. */
    @Test
    public void test_dueFullWalkWithNeitherFeedNorListingKeepsTheOldToken() {
        registerHelpers();
        fullWalkDue = true;
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueServerError();
            client.queueServerError();

            crawlAndExpectFailure(client, true, null);

            assertNull(crawlState.getToken("user:legacy"));
            assertEquals("T1", crawlState.getRemovalToken("user:legacy"));
        }
    }

    /** The trashing of a file another user listed is skipped, so the next run has to read it again. */
    @Test
    public void test_dueFullWalkWithASkippedTrashingKeepsTheOldToken() {
        registerHelpers();
        fullWalkDue = true;
        crawlTarget = GoogleDriveDataStore.TARGET_USERS;
        startPageTokens = "{\"user:b@example.com\":\"T1\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueFiles("f1", "");
            client.queueToken();
            client.queueChanges(change("f1", "\"trashed\":true"));
            client.queueServerError();

            crawlAndExpectFailure(client, true, null);

            assertTrue(deleteQueries.isEmpty());
            assertEquals("T1", crawlState.getRemovalToken("user:b@example.com"));
        }
    }

    /** Only the drive that was not listed is listed again, after the removals since its old token. */
    @Test
    public void test_dueFullWalkListsOnlyTheFailedDriveAgain() {
        registerHelpers();
        fullWalkDue = true;
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D1\":\"T1\",\"drive:D2\":\"T2\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueChanges();
            client.queueServerError();
            client.queueToken();
            client.queueChanges();
            client.queueFiles("f2", "");

            crawlAndExpectFailure(client, true, null);

            assertNull(crawlState.getToken("drive:D1"));
            assertEquals("T-NEW", crawlState.getToken("drive:D2"));
            assertTrue(crawlState.getLastFullWalk() > 0L);
        }
        startPageTokens = crawlState.toJson();
        fullWalkDue = false;
        resetRecords();
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueRemoval("f9");
            client.queueFiles("f1", "");
            client.queueChanges();

            crawl(client, true, null);

            assertEquals(1, deleteQueries.size());
            assertEquals(1, stored.size());
            final List<String> urls = client.transport.getRequestedUrls();
            assertEquals(5, urls.size());
            assertTrue(urls.get(2).contains("pageToken=T-NEXT"));
            assertTrue("the other drive resumes its feed", urls.get(4).contains("/changes?"));
            assertEquals("T-NEW", crawlState.getToken("drive:D1"));
            assertNull(crawlState.getRemovalToken("drive:D1"));
        }
    }

    /** The run fails, the walk is recorded, and every drive is still to be listed. */
    @Test
    public void test_dueFullWalkWithEveryDriveRefusedListsThemAllAgain() {
        registerHelpers();
        fullWalkDue = true;
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D1\":\"T1\",\"drive:D2\":\"T2\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            for (int i = 0; i < 2; i++) {
                client.queueToken();
                client.queueError(404, "notFound");
                client.queueError(404, "notFound");
            }

            crawlAndExpectFailure(client, true, null);

            assertNull(crawlState.getToken("drive:D1"));
            assertNull(crawlState.getToken("drive:D2"));
        }
        startPageTokens = crawlState.toJson();
        fullWalkDue = false;
        resetRecords();
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueChanges();
            client.queueFiles("f1", "");
            client.queueToken();
            client.queueChanges();
            client.queueFiles("f2", "");

            crawl(client, true, null);

            assertEquals(2, stored.size());
            final List<String> urls = client.transport.getRequestedUrls();
            assertTrue(urls.get(2).contains("pageToken=T1"));
            assertTrue(urls.get(5).contains("pageToken=T2"));
        }
    }

    /** The old document of a moved file goes before the drive which has the file now stores it. */
    @Test
    public void test_dueFullWalkKeepsAFileMovedToALaterDrive() {
        registerHelpers();
        fullWalkDue = true;
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D1\":\"T1\",\"drive:D2\":\"T2\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueRemoval("f1");
            client.queueFiles("f0", "");
            client.queueToken();
            client.queueChanges();
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertTrue(deleteQueries.isEmpty());
            assertEquals(2, stored.size());
        }
    }

    /** A drive which listed a file without indexing it again does not keep the document another drive reports as removed. */
    @Test
    public void test_dueFullWalkRemovesAListedFileWhichIsNotIndexedAgain() {
        registerHelpers();
        fullWalkDue = true;
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D1\":\"T1\",\"drive:D2\":\"T2\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueChanges();
            // over max_size, so f1 is listed but not stored
            client.transport.queueJson("{\"files\":[{\"id\":\"f1\",\"name\":\"f1.txt\",\"mimeType\":\"text/plain\",\"size\":\"99999999\","
                    + "\"permissions\":[{\"type\":\"user\",\"emailAddress\":\"a@example.com\"}]}]}");
            client.queueToken();
            client.queueRemoval("f1");
            client.queueFiles("f2", "");

            crawl(client, true, null);

            assertEquals(1, stored.size());
            assertEquals(1, deleteQueries.size());
        }
    }

    /** No listing reports a deletion, so a feed that could not be read is read again. */
    @Test
    public void test_failedFeedKeepsTheOldTokenWhenTheListingWorks() {
        registerHelpers();
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueServerError();
            client.queueToken();
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertEquals(1, stored.size());
            assertEquals("T1", crawlState.getToken("user:legacy"));
        }
    }

    @Test
    public void test_rejectedFeedIsReplacedWhenTheListingWorks() {
        registerHelpers();
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueError(410, "invalid");
            client.queueToken();
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertEquals("T-NEW", crawlState.getToken("user:legacy"));
        }
    }

    @Test
    public void test_dueFullWalkWithAFailedDeletionKeepsTheStoredState() {
        registerHelpers();
        fullWalkDue = true;
        deleteFailure = new IllegalStateException("search engine is down");
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueRemoval("f2");
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertTokensHeld();
        }
    }

    /** The second drive lost a file that the first one has: its removal would drop the document just indexed. */
    @Test
    public void test_dueFullWalkKeepsAFileAnotherDriveListed() {
        registerHelpers();
        fullWalkDue = true;
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D2\":\"T1\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueFiles("f1", "");
            client.queueToken();
            client.queueRemoval("f1");
            client.queueFiles("f2", "");
            // f1 was listed before its removal was read, so it is read once more
            client.transport.queueJson(fileJson("f1", permissions("a@example.com")));

            crawl(client, true, null);

            // the earlier document goes before the file is stored again
            assertEquals(1, deleteQueries.size());
            assertEquals(3, stored.size());
        }
    }

    /** An administrator who is not a member of a shared drive must not fail every run. */
    @Test
    public void test_refusedSharedDriveIsLeftOut() {
        for (final int status : new int[] { 404, 403 }) {
            registerHelpers();
            resetRecords();
            crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
            startPageTokens = "{}";
            try (ListingClient client = new ListingClient(new MockDriveTransport())) {
                client.queueDrives();
                client.queueToken();
                client.queueError(status, status == 404 ? "notFound" : "teamDriveMembershipRequired");
                client.queueToken();
                client.queueFiles("f1", "");

                crawl(client, true, null);

                assertEquals(1, stored.size());
                assertEquals(1, failureUrls.size());
                assertNull("the drive is listed in full again", crawlState.getToken("drive:D1"));
                assertEquals("T-NEW", crawlState.getToken("drive:D2"));
            }
        }
    }

    /** A drive read from its change feed counts as read, so the refused one does not fail the run. */
    @Test
    public void test_refusedSharedDriveBesideAChangeFeedIsLeftOut() {
        registerHelpers();
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        startPageTokens = "{\"drive:D2\":\"T1\"}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueToken();
            client.queueError(404, "notFound");
            client.queueChanges();

            crawl(client, true, null);

            assertNull(crawlState.getToken("drive:D1"));
            assertEquals("T-NEXT", crawlState.getToken("drive:D2"));
        }
    }

    @Test
    public void test_refusedUserListingIsLeftOut() {
        registerHelpers();
        crawlTarget = GoogleDriveDataStore.TARGET_USERS;
        startPageTokens = "{}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueError(403, "domainPolicy");
            client.queueToken();
            client.queueFiles("f1", "");

            crawl(client, true, null);

            assertEquals(1, stored.size());
            assertEquals(1, failureUrls.size());
            assertNull(crawlState.getToken("user:a@example.com"));
            assertEquals("T-NEW", crawlState.getToken("user:b@example.com"));
        }
    }

    /** E.g. the Drive service is turned off for the domain: leaving every user out would empty the index. */
    @Test
    public void test_refusalOfEveryListingFailsTheRun() {
        for (final String target : new String[] { GoogleDriveDataStore.TARGET_USERS, GoogleDriveDataStore.TARGET_SHARED_DRIVES }) {
            registerHelpers();
            resetRecords();
            crawlTarget = target;
            try (ListingClient client = new ListingClient(new MockDriveTransport())) {
                if (GoogleDriveDataStore.TARGET_SHARED_DRIVES.equals(target)) {
                    client.queueDrives();
                }
                client.queueError(403, "domainPolicy");
                client.queueError(403, "domainPolicy");

                crawlAndExpectFailure(client, false, null);

                assertEquals(2, failureUrls.size());
            }
        }
    }

    /** A wrong set up is not a refusal of one drive or user, even when another one can be read. */
    @Test
    public void test_setUpErrorIsNotARefusedListing() {
        for (final String reason : new String[] { "accessNotConfigured", "insufficientPermissions" }) {
            registerHelpers();
            resetRecords();
            crawlTarget = GoogleDriveDataStore.TARGET_USERS;
            try (ListingClient client = new ListingClient(new MockDriveTransport())) {
                client.queueError(403, reason);
                client.queueFiles("f1", "");

                crawlAndExpectFailure(client, false, null);

                assertEquals(1, stored.size());
            }
        }
    }

    @Test
    public void test_refusalAfterTheFirstPageFailsTheRun() {
        registerHelpers();
        crawlTarget = GoogleDriveDataStore.TARGET_SHARED_DRIVES;
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueDrives();
            client.queueFiles("f1", "\"nextPageToken\":\"p2\",");
            client.queueError(403, "insufficientFilePermissions");
            client.queueFiles("f2", "");

            crawlAndExpectFailure(client, false, null);

            assertEquals(2, stored.size());
        }
    }

    /** The legacy listing is the whole crawl, so a refusal leaves nothing out on purpose. */
    @Test
    public void test_refusedLegacyListingFailsTheRun() {
        registerHelpers();
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueError(404, "notFound");

            crawlAndExpectFailure(client, false, null);
        }
    }

    @Test
    public void test_incompleteSearchFailsTheRun() {
        registerHelpers();
        startPageTokens = "{}";
        try (ListingClient client = new ListingClient(new MockDriveTransport())) {
            client.queueToken();
            client.queueFiles("f1", "\"incompleteSearch\":true,");

            crawlAndExpectFailure(client, true, null);

            assertEquals(1, stored.size());
            assertNull(crawlState.getToken("user:legacy"));
        }
    }

    private void resetRecords() {
        deleteQueries.clear();
        stored.clear();
        failureUrls.clear();
        crawlState = null;
    }
}
