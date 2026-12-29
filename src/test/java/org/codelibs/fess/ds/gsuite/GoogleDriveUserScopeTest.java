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

import java.util.stream.Stream;
import java.util.Objects;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import org.codelibs.fesen.opensearch.index.query.QueryBuilder;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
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
import com.google.api.services.drive.model.Change;
import com.google.api.services.drive.model.File;
import com.google.api.services.drive.model.Permission;
import com.google.api.services.drive.model.User;
import com.google.auth.oauth2.GoogleCredentials;

/**
 * Tests a file that several impersonated users see from different viewpoints.
 */
public class GoogleDriveUserScopeTest extends UnitDsTestCase {

    private static final String OWNER = "owner@example.com";

    private final List<QueryBuilder> deleteQueries = new ArrayList<>();

    private final List<List<String>> storedRoles = new ArrayList<>();

    private final List<String> failureUrls = new ArrayList<>();

    private String crawlTarget = GoogleDriveDataStore.TARGET_USERS;

    private Throwable indexingFailure;

    private String startPageTokens = "{\"user:a@example.com\":\"T1\",\"user:b@example.com\":\"T1\"}";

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

    /** A client that serves fixed listings and change feeds, per user. */
    private static final class UsersClient extends GSuiteClient {

        private final Map<String, List<File>> listings = new HashMap<>();

        private final Map<String, List<Change>> feeds = new HashMap<>();

        private final List<String> users;

        private final String user;

        UsersClient(final String... users) {
            super(GSuiteClientApiTest.newFastRetryParams(), new MockDriveTransport());
            this.users = List.of(users);
            user = null;
        }

        private UsersClient(final UsersClient parent, final String user) {
            super(GSuiteClientApiTest.newFastRetryParams(), new MockDriveTransport());
            users = parent.users;
            this.user = user;
            listings.putAll(parent.listings);
            feeds.putAll(parent.feeds);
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
        public String getStartPageToken(final String driveId) {
            return "T-NEW";
        }

        @Override
        public String getChanges(final String pageToken, final String driveId, final Consumer<Change> consumer) {
            feeds.getOrDefault(user, List.of()).forEach(consumer);
            return "T-NEXT";
        }

        @Override
        public void getDrives(final Consumer<com.google.api.services.drive.model.Drive> consumer) {
            // no shared drives
        }

        @Override
        public List<String> listUsers(final String userQuery) {
            return users;
        }

        @Override
        public GSuiteClient forUser(final String userEmail) {
            return new UsersClient(this, userEmail);
        }

        @Override
        public void getFiles(final String q, final String corpora, final String spaces, final String fields,
                final Consumer<File> consumer) {
            listings.getOrDefault(user, List.of()).forEach(consumer);
        }

        /** The file as this user's feed or listing has it. */
        @Override
        public File getFile(final String id) {
            return Stream
                    .concat(feeds.getOrDefault(user, List.of()).stream().map(Change::getFile).filter(Objects::nonNull),
                            listings.getOrDefault(user, List.of()).stream())
                    .filter(file -> id.equals(file.getId()))
                    .findFirst()
                    .orElseThrow();
        }

        private UsersClient lists(final String userEmail, final File... files) {
            listings.put(userEmail, List.of(files));
            return this;
        }
    }

    private static File newFile(final String id) {
        return new File().setId(id)
                .setName(id + ".txt")
                .setMimeType("text/plain")
                .setWebViewLink("https://docs.google.com/document/d/" + id + "/edit")
                .setOwners(List.of(new User().setEmailAddress(OWNER)))
                .setSize(Long.valueOf(11L));
    }

    /** The copy of a user who can share the file: it carries the permissions. */
    private static File sharerCopy(final String id, final String... readers) {
        final List<Permission> permissions = new ArrayList<>();
        for (final String reader : readers) {
            permissions.add(new Permission().setType("user").setEmailAddress(reader));
        }
        return newFile(id).setPermissions(permissions);
    }

    private static String role(final String email) {
        return "1" + email;
    }

    private GoogleDriveDataStore newDataStore() {
        return new GoogleDriveDataStore() {
            @Override
            protected long deleteDocumentByQuery(final QueryBuilder queryBuilder) {
                deleteQueries.add(queryBuilder);
                return 1L;
            }

            @Override
            protected void refreshDocuments() {
                // there is no search engine
            }

            @Override
            protected DriveCrawlState newCrawlState(final DataConfig dataConfig) {
                return new DriveCrawlStateTest.CapturingState(dataConfig);
            }

            @Override
            protected String getFileContents(final GSuiteClient client, final File file, final boolean ignoreError) {
                return "hello world";
            }

            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                return ((Map<?, ?>) resultMap.get("file")).get(template);
            }
        };
    }

    private void crawl(final GSuiteClient client, final boolean incremental) {
        final DataConfig dataConfig = new DataConfig();
        dataConfig.setId("1");
        final DataStoreParams paramMap = GSuiteClientApiTest.newFastRetryParams();
        paramMap.put(GoogleDriveDataStore.CRAWL_TARGET, crawlTarget);
        if (incremental) {
            dataConfig.setHandlerParameter("incremental=true\nstart_page_tokens=" + startPageTokens + "\n" + DriveCrawlState.CRAWL_SIGNATURE
                    + "=" + new GoogleDriveDataStore().buildCrawlSignature(paramMap) + "\n" + DriveCrawlState.LAST_FULL_WALK + "="
                    + System.currentTimeMillis());
        }
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put(GoogleDriveDataStore.CRAWL_TARGET, crawlTarget);
        configMap.put(GoogleDriveDataStore.MAX_SIZE, Long.valueOf(10000000L));
        configMap.put(GoogleDriveDataStore.IGNORE_FOLDER, Boolean.TRUE);
        configMap.put(GoogleDriveDataStore.IGNORE_ERROR, Boolean.TRUE);
        configMap.put(GoogleDriveDataStore.SUPPORTED_MIMETYPES, new String[] { ".*" });
        configMap.put(GoogleDriveDataStore.PERMISSION_RESOLVERS, new ConcurrentHashMap<GSuiteClient, DrivePermissionResolver>());
        final IndexUpdateCallback callback = new IndexUpdateCallback() {
            @SuppressWarnings("unchecked")
            @Override
            public void store(final DataStoreParams params, final Map<String, Object> dataMap) {
                storedRoles.add((List<String>) dataMap.get("role"));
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
            public Throwable getFailure(final String configId) {
                return indexingFailure;
            }

            @Override
            public void commit() {
                // no-op
            }
        };
        newDataStore().storeFiles(dataConfig, callback, configMap, paramMap, Map.of("role", "roles"), new HashMap<>(), client);
    }

    private void assertStoredOnce(final String... emails) {
        assertEquals(1, storedRoles.size());
        assertEquals(Set.of(java.util.Arrays.stream(emails).map(GoogleDriveUserScopeTest::role).toArray()), Set.copyOf(storedRoles.get(0)));
    }

    /** A viewer is not given the permissions, so that copy must not decide the roles. */
    @Test
    public void test_sharerCopyAfterViewerCopyDecidesTheRoles() {
        registerHelpers();
        try (UsersClient client = new UsersClient("a@example.com", "b@example.com").lists("a@example.com", newFile("f1"))
                .lists("b@example.com", sharerCopy("f1", "a@example.com", "c@example.com"))) {
            crawl(client, false);

            assertStoredOnce(OWNER, "a@example.com", "c@example.com");
        }
    }

    @Test
    public void test_viewerCopyAfterSharerCopyAddsNothing() {
        registerHelpers();
        try (UsersClient client =
                new UsersClient("a@example.com", "b@example.com").lists("a@example.com", sharerCopy("f1", "c@example.com"))
                        .lists("b@example.com", newFile("f1"))) {
            crawl(client, false);

            assertStoredOnce(OWNER, "c@example.com");
        }
    }

    @Test
    public void test_fileSeenByViewersOnlyIsReadableByTheOwnerAndThoseViewers() {
        registerHelpers();
        try (UsersClient client = new UsersClient("a@example.com", "b@example.com", "c@example.com").lists("a@example.com", newFile("f1"))
                .lists("b@example.com", newFile("f1").setPermissions(new ArrayList<>()))) {
            crawl(client, false);

            assertStoredOnce(OWNER, "a@example.com", "b@example.com");
        }
    }

    @Test
    public void test_changesOfViewersOnlyIndexTheFileForThoseViewers() {
        registerHelpers();
        try (UsersClient client = new UsersClient("a@example.com", "b@example.com")) {
            client.feeds.put("a@example.com", List.of(new Change().setFileId("f1").setFile(newFile("f1"))));
            client.feeds.put("b@example.com", List.of(new Change().setFileId("f1").setFile(newFile("f1"))));

            crawl(client, true);

            assertStoredOnce(OWNER, "a@example.com", "b@example.com");
        }
    }

    private static Change removed(final String id) {
        return new Change().setFileId(id).setRemoved(Boolean.TRUE);
    }

    private static Change changed(final File file) {
        return new Change().setFileId(file.getId()).setFile(file);
    }

    private void crawlFeeds(final List<Change> first, final List<Change> second) {
        registerHelpers();
        try (UsersClient client = new UsersClient("a@example.com", "b@example.com")) {
            client.feeds.put("a@example.com", first);
            client.feeds.put("b@example.com", second);
            crawl(client, true);
        }
    }

    @Test
    public void test_removedChangeDeletesTheDocument() {
        crawlFeeds(List.of(removed("f1")), List.of());

        assertEquals(1, deleteQueries.size());
    }

    /** One user lost access, and another one reports the file as it is now. */
    @Test
    public void test_removedChangeKeepsAFileThatAnotherUserReportsAsChanged() {
        crawlFeeds(List.of(removed("f1")), List.of(changed(sharerCopy("f1", "b@example.com"))));

        assertTrue(deleteQueries.isEmpty());
        assertStoredOnce(OWNER, "b@example.com");
    }

    @Test
    public void test_removedChangeAfterTheChangeOfAnotherUserKeepsTheFile() {
        crawlFeeds(List.of(changed(sharerCopy("f1", "a@example.com"))), List.of(removed("f1")));

        // the earlier document goes before the file is stored again
        assertEquals(1, deleteQueries.size());
        // read once before the removal and once after it
        assertEquals(2, storedRoles.size());
        assertEquals(Set.of(role(OWNER), role("a@example.com")), Set.copyOf(storedRoles.get(1)));
    }

    @Test
    public void test_removedChangeKeepsAFileThatOnlyAViewerReportsAsChanged() {
        crawlFeeds(List.of(removed("f1")), List.of(changed(newFile("f1"))));

        assertTrue(deleteQueries.isEmpty());
        assertStoredOnce(OWNER, "b@example.com");
    }

    /** The old document may still name the user who lost access. */
    @Test
    public void test_removedChangeDeletesAFileThatCouldNotBeStoredAgain() {
        crawlFeeds(List.of(removed("f1")), List.of(changed(sharerCopy("f1", "b@example.com").setSize(Long.valueOf(100000000L)))));

        assertEquals(1, deleteQueries.size());
        assertTrue(storedRoles.isEmpty());
    }

    @Test
    public void test_removedChangeDeletesAFileThatAnotherUserReportsAsTrashed() {
        crawlFeeds(List.of(removed("f1")), List.of(changed(sharerCopy("f1", "b@example.com").setTrashed(Boolean.TRUE))));

        assertEquals(2, deleteQueries.size());
        assertTrue(storedRoles.isEmpty());
    }

    /** A new document that could not be sent leaves the earlier one, so it has to be removed. */
    @Test
    public void test_removedChangeDeletesTheDocumentWhenIndexingFails() {
        indexingFailure = new IllegalStateException("search engine is down");

        crawlFeeds(List.of(removed("f1")), List.of(changed(sharerCopy("f1", "b@example.com"))));

        assertEquals(1, deleteQueries.size());
    }

    /** A file listed in full by one user is visible now, whatever the feed of another one says. */
    @Test
    public void test_removedChangeKeepsAFileThatAnotherUserLists() {
        registerHelpers();
        startPageTokens = "{\"user:a@example.com\":\"T1\"}";
        try (UsersClient client =
                new UsersClient("a@example.com", "b@example.com").lists("b@example.com", sharerCopy("f1", "b@example.com"))) {
            client.feeds.put("a@example.com", List.of(removed("f1")));

            crawl(client, true);
        }

        assertTrue(deleteQueries.isEmpty());
        assertStoredOnce(OWNER, "b@example.com");
    }
}
