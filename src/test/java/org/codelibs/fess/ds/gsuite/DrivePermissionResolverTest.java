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
import java.util.concurrent.atomic.AtomicInteger;

import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.mylasta.direction.FessConfig;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.google.api.client.googleapis.json.GoogleJsonError;
import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpResponseException;
import com.google.api.services.drive.model.File;
import com.google.api.services.drive.model.Permission;
import com.google.api.services.drive.model.User;

/**
 * Tests for {@link DrivePermissionResolver}.
 */
public class DrivePermissionResolverTest extends UnitDsTestCase {

    @Override
    public void setUp(final TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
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
        });
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        ComponentUtil.register(new PermissionHelper() {
            {
                systemHelper = new SystemHelper();
            }
        }, "permissionHelper");
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    /**
     * Builds a resolver whose client is never touched, for pure conversion tests.
     * @param params The data store parameters.
     * @return The resolver.
     */
    private DrivePermissionResolver newResolver(final DataStoreParams params) {
        return new DrivePermissionResolver(null, params);
    }

    @Test
    public void test_toRole_user() {
        final Permission permission = new Permission().setType("user").setEmailAddress("a@example.com");
        assertEquals("1a@example.com", newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_group() {
        final Permission permission = new Permission().setType("group").setEmailAddress("g@example.com");
        assertEquals("2g@example.com", newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_domain() {
        final Permission permission = new Permission().setType("domain").setDomain("example.com");
        assertEquals("2example.com", newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_domainWithCustomFormat() {
        final DataStoreParams params = new DataStoreParams();
        params.put("domain_permission_format", "{group}gsuite-{domain}");
        final Permission permission = new Permission().setType("domain").setDomain("example.com");
        assertEquals("2gsuite-example.com", newResolver(params).toRole(permission));
    }

    @Test
    public void test_toRole_domainFormatYieldingNothingUsableIsNull() {
        final DataStoreParams params = new DataStoreParams();
        // No "{domain}" token, so the substituted value is the bare "{group}" prefix with nothing
        // following it. PermissionHelper#encode cannot turn that into a role, so the resolver must
        // drop the permission instead of letting a blank role reach the index. This mirrors
        // GoogleDriveDataStore#getDomainPermission, whose blank guard this resolver replaces.
        params.put("domain_permission_format", "{group}");
        final Permission permission = new Permission().setType("domain").setDomain("example.com");
        assertNull(newResolver(params).toRole(permission));
    }

    @Test
    public void test_toRole_anyone() {
        final Permission permission = new Permission().setType("anyone");
        assertEquals("Rguest", newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_deletedIsExcluded() {
        final Permission permission = new Permission().setType("user").setEmailAddress("a@example.com").setDeleted(Boolean.TRUE);
        assertNull(newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_domainWithoutFileDiscoveryIsExcluded() {
        final Permission permission = new Permission().setType("domain").setDomain("example.com").setAllowFileDiscovery(Boolean.FALSE);
        assertNull(newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_anyoneWithoutFileDiscoveryIsExcluded() {
        final Permission permission = new Permission().setType("anyone").setAllowFileDiscovery(Boolean.FALSE);
        assertNull(newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_userWithoutEmailIsExcluded() {
        final Permission permission = new Permission().setType("user");
        assertNull(newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_domainWithoutDomainValueIsExcluded() {
        final Permission permission = new Permission().setType("domain");
        assertNull(newResolver(new DataStoreParams()).toRole(permission));
        // An empty or whitespace-only domain must be dropped too, not substituted into the format.
        assertNull(newResolver(new DataStoreParams()).toRole(new Permission().setType("domain").setDomain("")));
        assertNull(newResolver(new DataStoreParams()).toRole(new Permission().setType("domain").setDomain("   ")));
    }

    @Test
    public void test_toRole_unknownTypeIsExcluded() {
        final Permission permission = new Permission().setType("teamDrive").setEmailAddress("a@example.com");
        assertNull(newResolver(new DataStoreParams()).toRole(permission));
    }

    @Test
    public void test_toRole_owner() {
        final User user = new User().setEmailAddress("o@example.com");
        assertEquals("1o@example.com", newResolver(new DataStoreParams()).toRole(user));
    }

    @Test
    public void test_toRole_ownerWithoutEmailIsExcluded() {
        final User user = new User().setDisplayName("Owner");
        assertNull(newResolver(new DataStoreParams()).toRole(user));
    }

    /**
     * A resolver whose permissions.list calls are recorded instead of issued.
     */
    private static final class RecordingResolver extends DrivePermissionResolver {

        /** Every "id:useDomainAdminAccess" pair passed to listPermissions. */
        private final List<String> calls = new ArrayList<>();

        /** The number of listPermissions invocations. */
        private final AtomicInteger count = new AtomicInteger();

        /** The permissions returned for a shared drive ID. */
        private final List<Permission> drivePermissions;

        /** The permissions returned for a file ID. */
        private final List<Permission> filePermissions;

        /** The folders answered by getFolder, keyed by ID. An unknown ID is a direct child of the drive D1. */
        private final Map<String, File> folders = new HashMap<>();

        /** The failures thrown by getFolder, keyed by ID. */
        private final Map<String, DataStoreException> folderFailures = new HashMap<>();

        /** The IDs passed to getFolder. */
        private final List<String> folderCalls = new ArrayList<>();

        /** The permissions returned for a particular ID, taking precedence over the two lists above. */
        private final Map<String, List<Permission>> permissionsById = new HashMap<>();

        /** The failures thrown by listPermissions, keyed by ID. */
        private final Map<String, DataStoreException> permissionFailures = new HashMap<>();

        RecordingResolver(final DataStoreParams params, final List<Permission> drivePermissions, final List<Permission> filePermissions) {
            super(null, params);
            this.drivePermissions = drivePermissions;
            this.filePermissions = filePermissions;
        }

        @Override
        protected List<Permission> listPermissions(final String id, final boolean useDomainAdminAccess) {
            calls.add(id + ":" + useDomainAdminAccess);
            count.incrementAndGet();
            if (permissionFailures.containsKey(id)) {
                throw permissionFailures.get(id);
            }
            if (permissionsById.containsKey(id)) {
                return permissionsById.get(id);
            }
            return useDomainAdminAccess ? drivePermissions : filePermissions;
        }

        @Override
        protected File getFolder(final String id) {
            folderCalls.add(id);
            if (folderFailures.containsKey(id)) {
                throw folderFailures.get(id);
            }
            final File folder = folders.get(id);
            return folder != null ? folder : new File().setId(id).setParents(List.of("D1"));
        }

        private void folder(final String id, final String parent, final boolean restricted) {
            folders.put(id, new File().setId(id).setParents(List.of(parent)).setInheritedPermissionsDisabled(restricted));
        }
    }

    @Test
    public void test_resolve_usesInlinePermissionsWithoutApiCall() {
        final RecordingResolver resolver = new RecordingResolver(new DataStoreParams(),
                Arrays.asList(new Permission().setType("user").setEmailAddress("drive@example.com")),
                Arrays.asList(new Permission().setType("user").setEmailAddress("file@example.com")));
        final File file = new File().setId("F1")
                .setDriveId("D1")
                .setOwners(Arrays.asList(new User().setEmailAddress("o@example.com")))
                .setPermissions(Arrays.asList(new Permission().setType("user").setEmailAddress("a@example.com")));

        final List<String> roles = resolver.resolve(file);

        assertEquals(0, resolver.count.get());
        assertEquals(2, roles.size());
        assertTrue(roles.contains("1o@example.com"));
        assertTrue(roles.contains("1a@example.com"));
    }

    @Test
    public void test_resolve_cachesSharedDriveAclPerDrive() {
        final RecordingResolver resolver = new RecordingResolver(new DataStoreParams(),
                Arrays.asList(new Permission().setType("group").setEmailAddress("team@example.com")),
                Arrays.asList(new Permission().setType("user").setEmailAddress("file@example.com")));
        final File first = new File().setId("F1").setDriveId("D1").setParents(List.of("D1"));
        final File second = new File().setId("F2").setDriveId("D1").setParents(List.of("D1"));

        final List<String> firstRoles = resolver.resolve(first);
        final List<String> secondRoles = resolver.resolve(second);

        assertEquals(1, resolver.count.get());
        assertEquals("D1:true", resolver.calls.get(0));
        assertEquals(1, firstRoles.size());
        assertEquals("2team@example.com", firstRoles.get(0));
        assertEquals(firstRoles, secondRoles);
    }

    @Test
    public void test_resolve_fetchesAugmentedPermissionsWithoutDomainAdminAccess() {
        final RecordingResolver resolver = new RecordingResolver(new DataStoreParams(),
                Arrays.asList(new Permission().setType("group").setEmailAddress("team@example.com")),
                Arrays.asList(new Permission().setType("user").setEmailAddress("file@example.com")));
        final File file = new File().setId("F1").setDriveId("D1").setParents(List.of("D1")).setHasAugmentedPermissions(Boolean.TRUE);

        final List<String> roles = resolver.resolve(file);

        assertEquals(2, resolver.count.get());
        assertEquals("D1:true", resolver.calls.get(0));
        assertEquals("F1:false", resolver.calls.get(1));
        assertEquals(2, roles.size());
        assertTrue(roles.contains("2team@example.com"));
        assertTrue(roles.contains("1file@example.com"));
    }

    @Test
    public void test_resolve_returnsEmptyWhenNothingIsResolvable() {
        final RecordingResolver resolver = new RecordingResolver(new DataStoreParams(), new ArrayList<>(), new ArrayList<>());
        final File file = new File().setId("F1");

        final List<String> roles = resolver.resolve(file);

        assertEquals(0, resolver.count.get());
        assertNotNull(roles);
        assertTrue(roles.isEmpty());
    }

    @Test
    public void test_resolve_deduplicatesOwnerAndPermission() {
        final RecordingResolver resolver = new RecordingResolver(new DataStoreParams(), new ArrayList<>(), new ArrayList<>());
        final File file = new File().setId("F1")
                .setOwners(Arrays.asList(new User().setEmailAddress("a@example.com")))
                .setPermissions(Arrays.asList(new Permission().setType("user").setEmailAddress("a@example.com")));

        final List<String> roles = resolver.resolve(file);

        assertEquals(1, roles.size());
        assertEquals("1a@example.com", roles.get(0));
    }

    private static Permission user(final String email) {
        return new Permission().setType("user").setEmailAddress(email);
    }

    private static Permission detailed(final String email, final boolean inherited) {
        return user(email).setPermissionDetails(List.of(new Permission.PermissionDetails().setInherited(inherited)));
    }

    private static File sharedFile(final String id, final String parent) {
        return new File().setId(id).setDriveId("D1").setParents(List.of(parent)).setMimeType("text/plain");
    }

    /** A resolver over D1/top/locked(restricted)/sub. */
    private static RecordingResolver restrictedTree() {
        final RecordingResolver resolver =
                new RecordingResolver(new DataStoreParams(), List.of(user("drive@example.com")), new ArrayList<>());
        resolver.folder("top", "D1", false);
        resolver.folder("locked", "top", true);
        resolver.folder("sub", "locked", false);
        resolver.permissionsById.put("locked", List.of(user("locked@example.com"), user("drive@example.com").setView("metadata")));
        return resolver;
    }

    private static DataStoreException apiFailure(final int status) {
        final GoogleJsonError details = new GoogleJsonError();
        return new DataStoreException("failed",
                new GoogleJsonResponseException(new HttpResponseException.Builder(status, "error", new HttpHeaders()), details));
    }

    private DataStoreException resolveFailure(final RecordingResolver resolver, final File file) {
        try {
            resolver.resolve(file);
        } catch (final DataStoreException e) {
            return e;
        }
        fail("a DataStoreException is expected");
        return null;
    }

    @Test
    public void test_toRole_permissionOfAViewIsExcluded() {
        final DrivePermissionResolver resolver = newResolver(new DataStoreParams());
        assertNull(resolver.toRole(user("a@example.com").setView("metadata")));
        assertNull(resolver.toRole(user("a@example.com").setView("published")));
    }

    @Test
    public void test_resolve_ignoresViewPermissionsInEveryTier() {
        final Permission metadata = user("meta@example.com").setView("metadata");
        final RecordingResolver resolver = new RecordingResolver(new DataStoreParams(), List.of(metadata), List.of(metadata));

        assertTrue(resolver.resolve(new File().setId("F1").setPermissions(List.of(metadata))).isEmpty());
        assertTrue(resolver.resolve(sharedFile("F2", "D1").setHasAugmentedPermissions(Boolean.TRUE)).isEmpty());
    }

    @Test
    public void test_resolve_takesTheRolesOfTheRestrictedAncestorInsteadOfTheDrive() {
        final RecordingResolver resolver = restrictedTree();

        assertEquals(List.of("1locked@example.com"), resolver.resolve(sharedFile("F1", "sub")));
        assertEquals(List.of("1locked@example.com"), resolver.resolve(sharedFile("F2", "sub")));
        assertEquals(List.of("1locked@example.com"), resolver.resolve(sharedFile("F3", "locked")));

        assertEquals(List.of("sub", "locked"), resolver.folderCalls);
        assertEquals(List.of("locked:false"), resolver.calls);
    }

    @Test
    public void test_resolve_takesTheNearestRestrictedAncestor() {
        final RecordingResolver resolver = restrictedTree();
        resolver.folder("inner", "sub", true);
        resolver.permissionsById.put("inner", List.of(user("inner@example.com")));

        assertEquals(List.of("1inner@example.com"), resolver.resolve(sharedFile("F1", "inner")));
    }

    @Test
    public void test_resolve_walksUpToTheDriveOnlyOnce() {
        final RecordingResolver resolver = restrictedTree();
        resolver.folder("open", "top", false);

        assertEquals(List.of("1drive@example.com"), resolver.resolve(sharedFile("F1", "open")));
        assertEquals(List.of("1drive@example.com"), resolver.resolve(sharedFile("F2", "open")));

        assertEquals(List.of("open", "top"), resolver.folderCalls);
        assertEquals(List.of("D1:true"), resolver.calls);
    }

    @Test
    public void test_resolve_aRestrictedFolderUsesItsOwnPermissions() {
        final RecordingResolver resolver = restrictedTree();
        final File folder = sharedFile("locked", "top").setMimeType("application/vnd.google-apps.folder");

        assertEquals(List.of("1locked@example.com"), resolver.resolve(folder));
    }

    @Test
    public void test_resolve_keepsOnlyDirectAugmentedPermissionsUnderARestrictedFolder() {
        final RecordingResolver resolver = restrictedTree();
        resolver.permissionsById.put("F1",
                List.of(detailed("direct@example.com", false), detailed("inherited@example.com", true), user("unknown@example.com")));

        final List<String> roles = resolver.resolve(sharedFile("F1", "sub").setHasAugmentedPermissions(Boolean.TRUE));

        assertEquals(List.of("1locked@example.com", "1direct@example.com"), roles);
    }

    @Test
    public void test_resolve_fetchesTheParentsOfAFileThatCarriesNone() {
        final RecordingResolver resolver = restrictedTree();
        resolver.folder("F1", "sub", false);

        assertEquals(List.of("1locked@example.com"), resolver.resolve(new File().setId("F1").setDriveId("D1")));
    }

    @Test
    public void test_resolve_neverUsesTheDriveAclWhenAnAncestorCannotBeRead() {
        final RecordingResolver resolver = restrictedTree();
        resolver.folderFailures.put("top", apiFailure(500));
        resolver.folder("open", "top", false);

        final DataStoreException first = resolveFailure(resolver, sharedFile("F1", "open"));
        final DataStoreException second = resolveFailure(resolver, sharedFile("F2", "open"));

        assertSame(first, second);
        assertFalse(DrivePermissionResolver.isAccessRefused(first));
        assertEquals(List.of("open", "top"), resolver.folderCalls);
        assertTrue(resolver.calls.isEmpty());
    }

    @Test
    public void test_resolve_neverUsesTheDriveAclWhenTheFolderPermissionsCannotBeRead() {
        final RecordingResolver resolver = restrictedTree();
        resolver.permissionFailures.put("locked", apiFailure(404));

        final DataStoreException first = resolveFailure(resolver, sharedFile("F1", "sub"));
        final DataStoreException second = resolveFailure(resolver, sharedFile("F2", "sub"));

        assertSame(first, second);
        assertTrue(DrivePermissionResolver.isAccessRefused(first));
        assertEquals(List.of("locked:false"), resolver.calls);
    }

    @Test
    public void test_resolve_addsNoDriveRolesWhenAParentIsNotVisible() {
        final RecordingResolver resolver = restrictedTree();
        resolver.folders.put("hidden", new File().setId("hidden"));
        resolver.permissionsById.put("F1", List.of(detailed("direct@example.com", false), detailed("inherited@example.com", true)));

        assertEquals(List.of("1direct@example.com"), resolver.resolve(sharedFile("F1", "hidden").setHasAugmentedPermissions(Boolean.TRUE)));
        assertTrue(resolver.resolve(sharedFile("F2", "hidden")).isEmpty());
        assertEquals(List.of("F1:false"), resolver.calls);
    }

    /** The document indexed earlier may carry the drive ACL, so a skipped file must lose it. */
    @Test
    public void test_resolve_refusedDriveAclDoesNotCoverAnInvisibleParent() {
        final RecordingResolver resolver = restrictedTree();
        resolver.permissionFailures.put("D1", apiFailure(403));
        resolver.folders.put("hidden", new File().setId("hidden"));
        final File hidden = sharedFile("F2", "hidden");

        assertTrue(resolver.resolve(sharedFile("F1", "top")).isEmpty());
        assertTrue(resolver.resolve(hidden).isEmpty());

        assertFalse(resolver.isDriveAclRefused(hidden));
    }

    @Test
    public void test_isDriveAclRefused_doesNotReadAFileWithoutParentsAgain() {
        final RecordingResolver resolver = restrictedTree();
        resolver.permissionFailures.put("D1", apiFailure(403));
        resolver.folder("F1", "top", false);
        final File file = new File().setId("F1").setDriveId("D1");

        assertTrue(resolver.resolve(file).isEmpty());
        assertTrue(resolver.isDriveAclRefused(file));
        assertEquals(List.of("F1", "top"), resolver.folderCalls);
    }

    @Test
    public void test_resolve_stopsAtTheDepthLimit() {
        final RecordingResolver resolver = restrictedTree();
        resolver.folder("a", "b", false);
        resolver.folder("b", "a", false);

        final DataStoreException e = resolveFailure(resolver, sharedFile("F1", "a"));

        assertFalse(DrivePermissionResolver.isAccessRefused(e));
        assertTrue(resolver.calls.isEmpty());
    }

    @Test
    public void test_resolve_refusedDriveAclDoesNotCoverARestrictedFolder() {
        final RecordingResolver resolver = restrictedTree();
        resolver.permissionFailures.put("D1", apiFailure(403));
        resolver.permissionsById.put("locked", new ArrayList<>());
        final File open = sharedFile("F1", "top");
        final File restricted = sharedFile("F2", "locked");

        assertTrue(resolver.resolve(open).isEmpty());
        assertTrue(resolver.resolve(restricted).isEmpty());

        assertTrue(resolver.isDriveAclRefused(open));
        assertFalse(resolver.isDriveAclRefused(restricted));
    }
}
