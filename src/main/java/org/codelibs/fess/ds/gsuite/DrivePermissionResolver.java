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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.util.ComponentUtil;

import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.services.drive.model.File;
import com.google.api.services.drive.model.Permission;
import com.google.api.services.drive.model.User;

/**
 * Converts Google Drive permissions into Fess search roles.
 * <p>
 * Google group membership is never expanded: a group permission becomes a role named after the
 * group, and Fess is expected to resolve the membership on the user side through SSO or LDAP.
 * </p>
 */
public class DrivePermissionResolver {

    private static final Logger logger = LogManager.getLogger(DrivePermissionResolver.class);

    /** Placeholder inside the domain role format that is replaced with the domain name. */
    protected static final String DOMAIN_PLACEHOLDER = "{domain}";

    /** Role name given to a {@code type=anyone} permission. */
    protected static final String GUEST_ROLE = "guest";

    /** Permission type granted to a single user. */
    protected static final String TYPE_USER = "user";

    /** Permission type granted to a Google group. */
    protected static final String TYPE_GROUP = "group";

    /** Permission type granted to every account in a Google Workspace domain. */
    protected static final String TYPE_DOMAIN = "domain";

    /** Permission type granted to anyone on the internet. */
    protected static final String TYPE_ANYONE = "anyone";

    /** The mime type of a folder. */
    protected static final String FOLDER_MIMETYPE = "application/vnd.google-apps.folder";

    /** The number of folders walked above an item, which is the nesting limit of Drive. */
    protected static final int MAX_FOLDER_DEPTH = 100;

    /** The client used to call permissions.list and files.get. */
    protected final GSuiteClient client;

    /** The role format applied to a {@code type=domain} permission. */
    protected final String domainPermissionFormat;

    /** Roles of a shared drive, keyed by drive ID. permissions.list runs once per drive. */
    protected final Map<String, List<String>> driveRoleCache = new ConcurrentHashMap<>();

    /** The shared drives whose permissions could not be fetched, keyed by drive ID. */
    protected final Map<String, DataStoreException> driveFailureCache = new ConcurrentHashMap<>();

    /** The shared drives whose permissions this client was refused. */
    protected final Set<String> refusedDrives = ConcurrentHashMap.newKeySet();

    /** The parents and the limited access flag of a folder, keyed by folder ID. */
    protected final Map<String, File> folderCache = new ConcurrentHashMap<>();

    /** Roles of a folder with limited access, keyed by folder ID. */
    protected final Map<String, List<String>> folderRoleCache = new ConcurrentHashMap<>();

    /** The folders that could not be read, keyed by folder ID. */
    protected final Map<String, DataStoreException> folderFailureCache = new ConcurrentHashMap<>();

    /** The folders whose permissions could not be fetched, keyed by folder ID. */
    protected final Map<String, DataStoreException> folderRoleFailureCache = new ConcurrentHashMap<>();

    /**
     * Constructs a resolver bound to a single client.
     *
     * @param client The client used to call permissions.list. May be null when only the conversion
     *            methods are used.
     * @param params The data store parameters.
     */
    public DrivePermissionResolver(final GSuiteClient client, final DataStoreParams params) {
        this.client = client;
        domainPermissionFormat =
                params.getAsString(GoogleDriveDataStore.DOMAIN_PERMISSION_FORMAT, GoogleDriveDataStore.DEFAULT_DOMAIN_PERMISSION_FORMAT);
    }

    /**
     * Resolves every Fess search role that must be attached to the given file.
     * <p>
     * Three tiers, in order:
     * </p>
     * <ol>
     * <li>the inline {@code permissions} of files.list, costing nothing extra;</li>
     * <li>for an item of a shared drive whose inline permissions are absent (the Drive API does not
     * populate them there), the permissions of the nearest folder with limited access, the item
     * itself included, and without such a folder the ACL of the shared drive, fetched with
     * {@code useDomainAdminAccess=true}. Both are cached;</li>
     * <li>for an item whose {@code hasAugmentedPermissions} is true, its own permissions, fetched
     * without {@code useDomainAdminAccess} because that flag is only honoured for shared drive
     * IDs. Under a folder with limited access only the direct ones count.</li>
     * </ol>
     * <p>
     * A permission of a view, such as {@code view=metadata}, never becomes a role. When Drive shows no
     * parent for the item or a folder above it, a folder with limited access cannot be ruled out, so
     * the second tier adds nothing and only the direct permissions count in the third.
     * </p>
     *
     * @param file The file.
     * @return The distinct search roles. Never null, but possibly empty.
     * @throws DataStoreException if permissions or a folder above the file could not be fetched. A
     *             refused fetch for a shared drive is not thrown, see {@link #getDriveRoles(String)}.
     */
    public List<String> resolve(final File file) {
        final Set<String> roles = new LinkedHashSet<>();
        if (file.getOwners() != null) {
            for (final User owner : file.getOwners()) {
                addRole(roles, toRole(owner));
            }
        }
        // only the direct permissions count when the drive ACL may not apply to the item
        boolean directOnly = false;
        final List<Permission> inlinePermissions = file.getPermissions();
        if (inlinePermissions != null && !inlinePermissions.isEmpty()) {
            addPermissionRoles(roles, inlinePermissions);
        } else {
            final String driveId = file.getDriveId();
            if (StringUtil.isNotBlank(driveId)) {
                try {
                    final String restrictedId = findRestrictedFolder(file);
                    directOnly = restrictedId != null;
                    roles.addAll(directOnly ? getFolderRoles(restrictedId) : getDriveRoles(driveId));
                } catch (final ParentNotVisibleException e) {
                    // e.g. shared with someone who is not a member of the drive: what it inherits is unknown
                    directOnly = true;
                    if (logger.isDebugEnabled()) {
                        logger.debug(e.getMessage());
                    }
                }
            }
        }
        if (Boolean.TRUE.equals(file.getHasAugmentedPermissions()) && StringUtil.isNotBlank(file.getId())) {
            final List<Permission> permissions = listPermissions(file.getId(), false);
            addPermissionRoles(roles, directOnly ? permissions.stream().filter(this::isDirect).toList() : permissions);
        }
        return new ArrayList<>(roles);
    }

    /**
     * Returns the nearest folder with limited access of a shared drive item: the item itself when it
     * is such a folder, or else the closest one above it.
     *
     * @param file An item of a shared drive.
     * @return The folder ID, or null when the walk reached the shared drive without finding one.
     * @throws DataStoreException if the walk could not be completed.
     */
    protected String findRestrictedFolder(final File file) {
        final String driveId = file.getDriveId();
        String id;
        if (FOLDER_MIMETYPE.equals(file.getMimeType())) {
            id = file.getId();
        } else {
            List<String> parents = file.getParents();
            if (parents == null || parents.isEmpty()) {
                // a user-defined "fields" projection may not ask for them; cached for isDriveAclRefused
                parents = getCachedFolder(file.getId()).getParents();
            }
            id = getParentId(file.getId(), parents);
        }
        for (int depth = 0; !driveId.equals(id); depth++) {
            if (depth >= MAX_FOLDER_DEPTH) {
                throw new DataStoreException("Too many folders above " + file.getId() + " in the shared drive " + driveId + ".");
            }
            final File folder = getCachedFolder(id);
            if (Boolean.TRUE.equals(folder.getInheritedPermissionsDisabled())) {
                return id;
            }
            id = getParentId(id, folder.getParents());
        }
        return null;
    }

    /**
     * Returns the parent of an item of a shared drive, which has exactly one.
     *
     * @param id The item ID.
     * @param parents The parents Drive reported.
     * @return The parent ID.
     * @throws ParentNotVisibleException if Drive reported none, so that the folders above are unknown.
     */
    protected String getParentId(final String id, final List<String> parents) {
        if (parents == null || parents.isEmpty()) {
            throw new ParentNotVisibleException("The parent of " + id + " is not visible.");
        }
        return parents.get(0);
    }

    /**
     * Returns a folder, or a file whose parents are unknown, calling files.get at most once per ID,
     * failures included.
     *
     * @param folderId The folder ID.
     * @return The folder.
     * @throws DataStoreException if the folder could not be read.
     */
    protected File getCachedFolder(final String folderId) {
        return folderCache.computeIfAbsent(folderId, id -> {
            final DataStoreException failure = folderFailureCache.get(id);
            if (failure != null) {
                throw failure;
            }
            try {
                return getFolder(id);
            } catch (final DataStoreException e) {
                folderFailureCache.put(id, e);
                throw e;
            }
        });
    }

    /**
     * Returns the roles of a folder with limited access, calling permissions.list at most once per
     * folder ID, failures included. Unlike {@link #getDriveRoles(String)} a refusal is thrown too: the
     * ACL of the shared drive is wider than that of the folder and must not stand in for it.
     *
     * @param folderId The folder ID.
     * @return The roles of the folder. Never null, but possibly empty.
     * @throws DataStoreException if the permissions could not be fetched.
     */
    protected List<String> getFolderRoles(final String folderId) {
        return folderRoleCache.computeIfAbsent(folderId, id -> {
            final DataStoreException failure = folderRoleFailureCache.get(id);
            if (failure != null) {
                throw failure;
            }
            final Set<String> roles = new LinkedHashSet<>();
            try {
                addPermissionRoles(roles, listPermissions(id, false));
            } catch (final DataStoreException e) {
                folderRoleFailureCache.put(id, e);
                throw e;
            }
            return new ArrayList<>(roles);
        });
    }

    /**
     * Returns whether a permission was given on the item itself.
     *
     * @param permission A permission of an item of a shared drive.
     * @return true when one of its details is not inherited.
     */
    protected boolean isDirect(final Permission permission) {
        return permission.getPermissionDetails() != null
                && permission.getPermissionDetails().stream().anyMatch(detail -> Boolean.FALSE.equals(detail.getInherited()));
    }

    /**
     * Returns the roles of a shared drive, calling permissions.list at most once per drive ID.
     * <p>
     * A refused request (see {@link #isAccessRefused(Throwable)}) is logged and cached as an empty
     * list. The caller then falls back to {@code default_permissions}, and the file is skipped when
     * that is unset, see {@link #isDriveAclRefused(File)}. Any other failure says nothing about who can read the drive, so it is
     * thrown, and remembered so that a broken drive does not trigger one failing request per file.
     * </p>
     *
     * @param driveId The shared drive ID.
     * @return The roles of the shared drive. Never null, but possibly empty.
     * @throws DataStoreException if the permissions could not be fetched.
     */
    protected List<String> getDriveRoles(final String driveId) {
        return driveRoleCache.computeIfAbsent(driveId, id -> {
            final DataStoreException failure = driveFailureCache.get(id);
            if (failure != null) {
                throw failure;
            }
            final Set<String> roles = new LinkedHashSet<>();
            try {
                addPermissionRoles(roles, listPermissions(id, true));
            } catch (final Exception e) {
                if (!isAccessRefused(e)) {
                    final DataStoreException wrapped = new DataStoreException("Failed to get the permissions of a shared drive: " + id, e);
                    driveFailureCache.put(id, wrapped);
                    throw wrapped;
                }
                refusedDrives.add(id);
                logger.warn("Failed to get the permissions of a shared drive: {}", id, e);
            }
            return new ArrayList<>(roles);
        });
    }

    /**
     * Returns whether the ACL of the shared drive of a resolved file was refused to this client. An
     * empty result of {@link #resolve(File)} is then no statement about who can read the file: a user
     * who is not a domain administrator is refused while the administrator is not.
     *
     * @param file A file that has been resolved.
     * @return true when the file depends on a shared drive ACL that was refused.
     */
    protected boolean isDriveAclRefused(final File file) {
        if (file.getPermissions() != null && !file.getPermissions().isEmpty() || StringUtil.isBlank(file.getDriveId())
                || !refusedDrives.contains(file.getDriveId())) {
            return false;
        }
        try {
            return findRestrictedFolder(file) == null;
        } catch (final ParentNotVisibleException e) {
            return false;
        }
    }

    /**
     * Returns whether a failed permissions.list means that this identity may not read the ACL, as
     * opposed to a failure that may not happen again, such as a server error or an exhausted quota.
     * Only an error Drive reported counts: a 403 without error details may come from a proxy or from
     * the token request.
     *
     * @param t The failure.
     * @return true for a 404, or a 403 that does not report a rate limit or a quota.
     */
    protected static boolean isAccessRefused(final Throwable t) {
        final Throwable cause = t instanceof GoogleJsonResponseException ? t : t.getCause();
        if (!(cause instanceof final GoogleJsonResponseException e) || e.getDetails() == null) {
            return false;
        }
        if (e.getStatusCode() != 403) {
            return e.getStatusCode() == 404;
        }
        // e.g. dailyLimitExceeded and quotaExceeded, which isRetryable does not cover
        final String content = e.getContent();
        return !GSuiteClient.isRetryable(e)
                && (content == null || !content.contains("LimitExceeded\"") && !content.contains("\"quotaExceeded\""));
    }

    /**
     * Converts every permission and adds the non-null results to the given set.
     *
     * @param roles The destination set.
     * @param permissions The permissions to convert. May be null.
     */
    protected void addPermissionRoles(final Set<String> roles, final List<Permission> permissions) {
        if (permissions == null) {
            return;
        }
        for (final Permission permission : permissions) {
            addRole(roles, toRole(permission));
        }
    }

    /**
     * Adds a role to the given set unless it is null or blank.
     *
     * @param roles The destination set.
     * @param role The role.
     */
    protected void addRole(final Set<String> roles, final String role) {
        if (StringUtil.isNotBlank(role)) {
            roles.add(role);
        }
    }

    /**
     * Converts a single Drive permission into a Fess search role.
     * <p>
     * Returns null when the permission grants nothing indexable: it belongs to a view, it was deleted, it is a
     * {@code domain} or {@code anyone} permission with {@code allowFileDiscovery=false} (link-only
     * sharing, which is not discoverable in Drive itself either), it carries no principal value, or
     * its type is not one Fess can express.
     * </p>
     *
     * @param permission The Drive permission.
     * @return The search role, or null when the permission must not become a role.
     */
    public String toRole(final Permission permission) {
        if (permission == null) {
            return null;
        }
        // e.g. view=metadata, which shows a folder with limited access but not its content
        if (StringUtil.isNotBlank(permission.getView())) {
            return null;
        }
        if (Boolean.TRUE.equals(permission.getDeleted())) {
            return null;
        }
        final String type = permission.getType();
        if (type == null) {
            return null;
        }
        switch (type) {
        case TYPE_USER: {
            final String email = permission.getEmailAddress();
            if (StringUtil.isBlank(email)) {
                return null;
            }
            return ComponentUtil.getSystemHelper().getSearchRoleByUser(email);
        }
        case TYPE_GROUP: {
            final String email = permission.getEmailAddress();
            if (StringUtil.isBlank(email)) {
                return null;
            }
            return ComponentUtil.getSystemHelper().getSearchRoleByGroup(email);
        }
        case TYPE_DOMAIN: {
            if (Boolean.FALSE.equals(permission.getAllowFileDiscovery())) {
                return null;
            }
            final String domain = permission.getDomain();
            if (StringUtil.isBlank(domain)) {
                return null;
            }
            final String encoded = ComponentUtil.getPermissionHelper().encode(domainPermissionFormat.replace(DOMAIN_PLACEHOLDER, domain));
            // A format that encodes to nothing usable must drop the permission rather than let a
            // blank role reach the index.
            if (StringUtil.isBlank(encoded)) {
                return null;
            }
            return encoded;
        }
        case TYPE_ANYONE: {
            if (Boolean.FALSE.equals(permission.getAllowFileDiscovery())) {
                return null;
            }
            return ComponentUtil.getSystemHelper().getSearchRoleByRole(GUEST_ROLE);
        }
        default:
            if (logger.isDebugEnabled()) {
                logger.debug("Unsupported permission type: {}", type);
            }
            return null;
        }
    }

    /**
     * Converts a file owner into a Fess search role.
     *
     * @param user The owner.
     * @return The search role, or null when the owner carries no email address.
     */
    public String toRole(final User user) {
        if (user == null) {
            return null;
        }
        final String email = user.getEmailAddress();
        if (StringUtil.isBlank(email)) {
            return null;
        }
        return ComponentUtil.getSystemHelper().getSearchRoleByUser(email);
    }

    /**
     * Calls permissions.list through the bound client. Exists as an override point for tests.
     *
     * @param id The file ID or the shared drive ID.
     * @param useDomainAdminAccess Whether to issue the request as a domain administrator.
     * @return The permissions. Never null.
     */
    protected List<Permission> listPermissions(final String id, final boolean useDomainAdminAccess) {
        return client.getPermissions(id, useDomainAdminAccess);
    }

    /**
     * Calls files.get through the bound client. Exists as an override point for tests.
     *
     * @param id The file ID or the folder ID.
     * @return The file with its parents and limited access flag.
     */
    protected File getFolder(final String id) {
        return client.getFolder(id);
    }

    /** Thrown when Drive does not show the parent of an item of a shared drive to this client. */
    protected static class ParentNotVisibleException extends DataStoreException {

        private static final long serialVersionUID = 1L;

        /**
         * Constructs a new ParentNotVisibleException.
         *
         * @param message The detail message.
         */
        protected ParentNotVisibleException(final String message) {
            super(message);
        }
    }
}
