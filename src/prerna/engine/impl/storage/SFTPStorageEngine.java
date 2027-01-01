/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.engine.impl.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.Security;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.bouncycastle.crypto.CryptoServicesRegistrar;

import com.hierynomus.sshj.key.KeyAlgorithms;
import com.hierynomus.sshj.transport.cipher.BlockCiphers;
import com.hierynomus.sshj.transport.kex.DHGroups;
import com.hierynomus.sshj.transport.kex.ExtInfoClientFactory;
import com.hierynomus.sshj.transport.kex.ExtendedDHGroups;
import com.hierynomus.sshj.transport.mac.Macs;

import net.schmizz.sshj.DefaultConfig;
import net.schmizz.sshj.SSHClient;
import net.schmizz.sshj.SecurityProfile;
import net.schmizz.sshj.sftp.FileAttributes;
import net.schmizz.sshj.sftp.FileMode;
import net.schmizz.sshj.sftp.FileMode.Type;
import net.schmizz.sshj.sftp.RemoteResourceInfo;
import net.schmizz.sshj.sftp.SFTPClient;
import net.schmizz.sshj.sftp.SFTPFileTransfer;
import net.schmizz.sshj.transport.kex.ECDHNistP;
import net.schmizz.sshj.transport.verification.PromiscuousVerifier;
import net.schmizz.sshj.xfer.FileSystemFile;
import net.schmizz.sshj.xfer.LocalDestFile;
import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Keeps files on an SFTP server, signed in with a user name and password. By
 * default one connection is opened with the engine, shared by every call and
 * opened again when it is lost; with {@code NEW_CONNECTION} set to true each
 * call opens its own and closes it when it is done. SFTP has no object versions
 * and no user metadata, so a version id is refused and metadata is not stored.
 */
public class SFTPStorageEngine extends AbstractStorageEngine {

	private static final Logger classLogger = LogManager.getLogger(SFTPStorageEngine.class);

	private static final String KEEP_ALIVE_INTERVAL = "KEEP_ALIVE_INTERVAL";
	private static final String SSH_TIMEOUT = "SSH_TIMEOUT";
	private static final String NEW_CONNECTION = "NEW_CONNECTION";

	// sftp keeps modified times in whole seconds, so anything under a second apart
	// is the same file as far as a sync is concerned
	private static final long SFTP_MTIME_TOLERANCE_MILLIS = 1000L;

	private transient SSHClient sshClient = null;
	private transient SFTPClient sftpClient = null;

	private String host = null;
	private String port = "22";
	private transient String username = null;
	private transient String password = null;

	// this is in seconds
	private int keepAlive = 60;
	// this is in millisecond
	private int sshConnectionTimeout = 300000; // 5min
	// do we always establish a new connection
	private boolean newConnection = false;

	@Override
	public StorageTypeEnum getStorageType() {
		return StorageTypeEnum.SFTP;
	}

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		this.host = smssProp.getProperty(Constants.HOSTNAME);
		this.port = smssProp.getProperty(Constants.PORT);
		if (this.port == null || this.port.isEmpty()) {
			this.port = "22"; // default sftp port
		}
		this.username = smssProp.getProperty(Constants.USERNAME);
		this.password = smssProp.getProperty(Constants.PASSWORD);

		if (this.smssProp.getProperty(KEEP_ALIVE_INTERVAL) != null) {
			String keepAliveStr = this.smssProp.getProperty(KEEP_ALIVE_INTERVAL);
			if (!(keepAliveStr = keepAliveStr.trim()).isEmpty()) {
				try {
					this.keepAlive = Integer.parseInt(keepAliveStr);
				} catch (Exception e) {
					classLogger.error("Failed to parse {}='{}'. Using default keepAlive={}.", KEEP_ALIVE_INTERVAL,
							keepAliveStr, this.keepAlive, e);
				}
			}
		}
		if (this.smssProp.getProperty(SSH_TIMEOUT) != null) {
			String sshConnectionTimeoutStr = this.smssProp.getProperty(SSH_TIMEOUT);
			if (!(sshConnectionTimeoutStr = sshConnectionTimeoutStr.trim()).isEmpty()) {
				try {
					this.sshConnectionTimeout = Integer.parseInt(sshConnectionTimeoutStr);
				} catch (Exception e) {
					classLogger.error("Failed to parse {}='{}'. Using default sshConnectionTimeout={}.", SSH_TIMEOUT,
							sshConnectionTimeoutStr, this.sshConnectionTimeout, e);
				}
			}
		}
		if (this.smssProp.getProperty(NEW_CONNECTION) != null) {
			String newConnectionStr = this.smssProp.getProperty(NEW_CONNECTION);
			if (!(newConnectionStr = newConnectionStr.trim()).isEmpty()) {
				this.newConnection = Boolean.parseBoolean(newConnectionStr);
			}
		}

		if (!this.newConnection) {
			getSharedClient();
		}
	}

	/**
	 * Offer SSHJ's widest algorithm set ({@link SecurityProfile#LEGACY}) in
	 * standard mode, so older SFTP servers still connect. In FIPS deployments
	 * restrict negotiation to the algorithms docker/SSHJ-FIPS.md enables, since
	 * every SSHJ profile also offers algorithms outside that policy. See
	 * docker/SSHJ-FIPS.md for the complete inventory and policy exclusions.
	 *
	 * @return the algorithms to negotiate a connection with
	 * @throws IllegalStateException if FIPS is requested but BCFIPS is not the
	 *                               first provider in approved-only mode
	 */
	static DefaultConfig createSshConfig() {
		boolean fipsRequested = Boolean.getBoolean("org.bouncycastle.fips.approved_only")
				|| Boolean.parseBoolean(System.getenv("SEMOSS_FIPS"));
		if (!fipsRequested) {
			return new DefaultConfig(SecurityProfile.LEGACY);
		}

		// Do not silently use another provider when the deployment requests FIPS.
		if (Security.getProvider("BCFIPS") == null || !"BCFIPS".equals(Security.getProviders()[0].getName())
				|| !CryptoServicesRegistrar.isInApprovedOnlyMode()) {
			throw new IllegalStateException("FIPS SFTP requires BCFIPS as the first provider in approved-only mode");
		}

		DefaultConfig config = new DefaultConfig();
		config.setKeyExchangeFactories(
				List.of(new ECDHNistP.Factory256(), new ECDHNistP.Factory384(), new ECDHNistP.Factory521(),
						DHGroups.Group14SHA256(), DHGroups.Group15SHA512(), DHGroups.Group16SHA512(),
						DHGroups.Group17SHA512(), DHGroups.Group18SHA512(), ExtendedDHGroups.Group14SHA256AtSSH(),
						ExtendedDHGroups.Group15SHA256(), ExtendedDHGroups.Group15SHA256AtSSH(),
						ExtendedDHGroups.Group15SHA384AtSSH(), ExtendedDHGroups.Group16SHA256(),
						ExtendedDHGroups.Group16SHA384AtSSH(), ExtendedDHGroups.Group16SHA512AtSSH(),
						ExtendedDHGroups.Group18SHA512AtSSH(), new ExtInfoClientFactory()));
		config.setKeyAlgorithms(List.of(KeyAlgorithms.RSASHA512(), KeyAlgorithms.RSASHA256(),
				KeyAlgorithms.ECDSASHANistp256(), KeyAlgorithms.ECDSASHANistp384(), KeyAlgorithms.ECDSASHANistp521(),
				KeyAlgorithms.EdDSA25519()));
		config.setCipherFactories(
				List.of(BlockCiphers.AES256CTR(), BlockCiphers.AES192CTR(), BlockCiphers.AES128CTR()));
		config.setMACFactories(
				List.of(Macs.HMACSHA2512Etm(), Macs.HMACSHA2256Etm(), Macs.HMACSHA2512(), Macs.HMACSHA2256()));
		return config;
	}

	/**
	 * Opens a connection to the server and signs in. The caller closes it. When the
	 * sign in fails, the connection is closed here.
	 *
	 * @return the connected client
	 * @throws Exception if the server cannot be reached or refuses the sign in
	 */
	private SSHClient getSSHClient() throws Exception {
		SSHClient sshClient = new SSHClient(createSshConfig());
		try {
			sshClient.loadKnownHosts();
		} catch (IOException e) {
			classLogger.warn("Continuing without the known hosts file: {}", e.getMessage());
		}
		sshClient.addHostKeyVerifier(new PromiscuousVerifier());
		// connecting applies the timeouts and starts the keep alive, so they are set
		// first. Zero means no timeout, and a negative one is not accepted
		int timeout = Math.max(this.sshConnectionTimeout, 0);
		sshClient.setConnectTimeout(timeout);
		sshClient.setTimeout(timeout);
		sshClient.getConnection().getKeepAlive().setKeepAliveInterval(this.keepAlive);
		try {
			sshClient.connect(this.host, Integer.parseInt(this.port.trim()));
			sshClient.authPassword(this.username, this.password);
		} catch (Exception e) {
			close(null, sshClient);
			throw e;
		}
		return sshClient;
	}

	/**
	 * The SFTP client that the calls share. A connection that was lost, such as by
	 * a restart of the server, is opened again.
	 *
	 * @return the connected client, which the caller leaves open
	 * @throws Exception if the server cannot be reached or refuses the sign in
	 */
	private synchronized SFTPClient getSharedClient() throws Exception {
		if (this.sftpClient == null || !this.sshClient.isConnected()) {
			close(null, this.sshClient);
			this.sftpClient = null;
			classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
			this.sshClient = getSSHClient();
			this.sftpClient = this.sshClient.newSFTPClient();
			classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
		}
		return this.sftpClient;
	}

	@Override
	public void close() {
		close(this.sftpClient, this.sshClient);
	}

	/**
	 * Closes an SFTP client and the connection it runs on. A close that fails is
	 * logged and not thrown.
	 *
	 * @param sftpClient the SFTP client, or null when there is none to close
	 * @param sshClient  the connection, or null when there is none to close
	 */
	private void close(SFTPClient sftpClient, SSHClient sshClient) {
		if (sftpClient != null) {
			try {
				sftpClient.close();
			} catch (IOException e) {
				classLogger.error("Failed to close SFTP client for host={} port={}.", this.host, this.port, e);
			}
		}
		if (sshClient != null) {
			try {
				sshClient.disconnect();
			} catch (IOException e) {
				classLogger.error("Failed to disconnect SSH client for host={} port={}.", this.host, this.port, e);
			}
		}
	}

	@Override
	public List<String> list(String path) throws Exception {
		List<Map<String, Object>> details = listDetails(path);
		List<String> names = new ArrayList<>(details.size());
		for (Map<String, Object> item : details) {
			Object nameObj = item.get("Name");
			if (nameObj == null) {
				continue;
			}
			String name = nameObj.toString();
			boolean isDir = Boolean.TRUE.equals(item.get("IsDir"));
			names.add(isDir ? name + "/" : name);
		}
		return names;
	}

	@Override
	public List<Map<String, Object>> listDetails(String path) throws Exception {
		// each entry has the same keys as an entry of the rclone engines, such as
		// [
		// {Path=Uber Eats July 17.pdf, Name=Uber Eats July 17.pdf, Size=51049.0,
		// MimeType=application/pdf, ModTime=2023-07-17T20:54:33.767000000Z,
		// IsDir=false, Tier=STANDARD},
		// {Path=college.csv, Name=college.csv, Size=1698156.0, MimeType=text/csv,
		// ModTime=2023-07-15T17:30:38.574000000Z, IsDir=false, Tier=STANDARD},
		// {Path=testFolder, Name=testFolder, Size=0.0, MimeType=inode/directory,
		// ModTime=2023-07-18T17:46:11.358608500-04:00, IsDir=true}
		// ]

		SSHClient sshClient = null;
		SFTPClient sftpClient = null;
		String basePath = path == null ? "" : path.replace("\\", "/").trim();
		if (basePath.isEmpty()) {
			basePath = "/";
		} else {
			if (!basePath.startsWith("/")) {
				basePath = "/" + basePath;
			}
			while (basePath.length() > 1 && basePath.endsWith("/")) {
				basePath = basePath.substring(0, basePath.length() - 1);
			}
		}
		try {
			if (this.newConnection) {
				classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
				sshClient = getSSHClient();
				sftpClient = sshClient.newSFTPClient();
				classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
			} else {
				sftpClient = getSharedClient();
			}

			List<RemoteResourceInfo> info = sftpClient.ls(path);
			List<Map<String, Object>> names = new ArrayList<>(info.size());
			for (RemoteResourceInfo remoteInfo : info) {
				String name = remoteInfo.getName();
				if (".".equals(name) || "..".equals(name)) {
					continue;
				}
				Map<String, Object> item = new HashMap<>();
				item.put("Name", name);
				item.put("Path", "/".equals(basePath) ? "/" + name : basePath + "/" + name);
				FileAttributes attributes = remoteInfo.getAttributes();
				item.put("Size", attributes.getSize());
				boolean isDir = attributes.getType() == Type.DIRECTORY;
				item.put("MimeType", isDir ? "inode/directory" : null);
				item.put("ModTime", Instant.ofEpochMilli(attributes.getMtime() * 1000L).toString());
				item.put("IsDir", isDir);
				item.put("Metadata", Collections.emptyMap());
				names.add(item);
			}
			return names;
		} finally {
			if (this.newConnection) {
				close(sftpClient, sshClient);
			}
		}
	}

	@Override
	public StorageSyncStatus syncLocalToStorage(String localPath, String storagePath, Map<String, Object> metadata)
			throws Exception {
		if (metadata != null && !metadata.isEmpty()) {
			// there is nowhere to put it - sftp only carries file attributes
			classLogger.warn("SFTP has no user metadata, ignoring {} entries for: {}", metadata.size(), storagePath);
		}

		Path localFolder = Paths.get(localPath);
		if (!Files.isDirectory(localFolder)) {
			throw new IllegalArgumentException("Local path is not a directory: " + localPath);
		}
		String remoteFolder = toRemotePath(storagePath);

		SSHClient sshClient = null;
		SFTPClient sftpClient = null;
		try {
			if (this.newConnection) {
				classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
				sshClient = getSSHClient();
				sftpClient = sshClient.newSFTPClient();
				classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
			} else {
				sftpClient = getSharedClient();
			}

			// one walk of what is already there, so the comparison below is local
			Map<String, StoredObjectStat> stored = new HashMap<>();
			collectStoredFiles(sftpClient, remoteFolder, "", stored);

			List<Path> localFiles = listFilesToUpload(localFolder);

			List<String> uploadedFiles = new ArrayList<>();
			List<String> skippedFiles = new ArrayList<>();
			List<String> failedFiles = new ArrayList<>();
			for (Path localFile : localFiles) {
				String relativePath = localFolder.relativize(localFile).toString().replace("\\", "/").trim();
				String targetPath = remoteFolder + "/" + relativePath;
				try {
					if (!needsUpload(localFile, stored.get(relativePath), SFTP_MTIME_TOLERANCE_MILLIS)) {
						skippedFiles.add(targetPath);
						continue;
					}
					int lastSlash = targetPath.lastIndexOf('/');
					if (lastSlash > 0) {
						sftpClient.mkdirs(targetPath.substring(0, lastSlash));
					}
					// sshj preserves the local mtime by default, which is what lets the
					// comparison above work on the next pass
					sftpClient.put(new FileSystemFile(localFile.toString()), targetPath);
					uploadedFiles.add(targetPath);
				} catch (Exception e) {
					// one bad file should not abandon the rest of the folder
					classLogger.error("Failed to upload {} to {}", localFile, targetPath, e);
					failedFiles.add(targetPath);
				}
			}

			classLogger.info("Sync of {} to {} uploaded {}, skipped {}, failed {}", localPath, remoteFolder,
					uploadedFiles.size(), skippedFiles.size(), failedFiles.size());
			return StorageSyncStatus.of(remoteFolder, uploadedFiles, skippedFiles, failedFiles);
		} finally {
			if (this.newConnection) {
				close(sftpClient, sshClient);
			}
		}
	}

	@Override
	public void syncStorageToLocal(String storagePath, String localPath) throws Exception {
		String remoteFolder = toRemotePath(storagePath);
		Path localFolder = Paths.get(localPath);
		Files.createDirectories(localFolder);

		SSHClient sshClient = null;
		SFTPClient sftpClient = null;
		try {
			if (this.newConnection) {
				classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
				sshClient = getSSHClient();
				sftpClient = sshClient.newSFTPClient();
				classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
			} else {
				sftpClient = getSharedClient();
			}

			if (sftpClient.statExistence(remoteFolder) == null) {
				throw new IllegalArgumentException("Storage path does not exist: " + storagePath);
			}

			// unlike the upload side this pulls everything down, matching how the other
			// engines behave when the local copy is treated as disposable
			int downloaded = downloadDirectoryContents(sftpClient, remoteFolder, localFolder);
			classLogger.info("Sync of {} to {} downloaded {} files", remoteFolder, localPath, downloaded);
		} finally {
			if (this.newConnection) {
				close(sftpClient, sshClient);
			}
		}
	}

	/**
	 * Turns a user supplied storage path into the absolute remote path sshj wants.
	 * Everything here is rooted at the server's path, so a relative path and an
	 * absolute one mean the same thing.
	 *
	 * @param storagePath the path as it came in, may be null or empty for the root
	 * @return the path with a leading slash and no trailing one
	 */
	private String toRemotePath(String storagePath) {
		String normalized = normalizeStoragePrefixPath(storagePath);
		return normalized.isEmpty() ? "/" : "/" + normalized;
	}

	/**
	 * Walks the server below the given folder and records the size and modified
	 * time of every file, keyed by its path relative to that folder.
	 *
	 * @param sftpClient      the open client
	 * @param remoteDirectory the directory to walk, absolute
	 * @param relativePrefix  where this directory sits under the sync root
	 * @param stored          collects the results
	 * @throws IOException if a listing fails for a reason other than the folder not
	 *                     being there
	 */
	private void collectStoredFiles(SFTPClient sftpClient, String remoteDirectory, String relativePrefix,
			Map<String, StoredObjectStat> stored) throws IOException {
		if (sftpClient.statExistence(remoteDirectory) == null) {
			// nothing uploaded yet, so every local file is new
			return;
		}
		for (RemoteResourceInfo remoteInfo : sftpClient.ls(remoteDirectory)) {
			String name = remoteInfo.getName();
			if (".".equals(name) || "..".equals(name)) {
				continue;
			}
			String relativePath = relativePrefix.isEmpty() ? name : relativePrefix + "/" + name;
			FileAttributes attributes = remoteInfo.getAttributes();
			if (attributes.getType() == Type.DIRECTORY) {
				collectStoredFiles(sftpClient, remoteInfo.getPath(), relativePath, stored);
			} else {
				// sftp reports mtime in whole seconds
				stored.put(relativePath, new StoredObjectStat(attributes.getSize(), attributes.getMtime() * 1000L));
			}
		}
	}

	/**
	 * Copies the contents of a remote directory into a local one, without nesting
	 * the remote directory's own name underneath it.
	 *
	 * @param sftpClient      the open client
	 * @param remoteDirectory the directory to read, absolute
	 * @param localDirectory  where its contents land
	 * @return how many files were written
	 * @throws IOException              if a read or write fails
	 * @throws IllegalArgumentException if the server answers with a name that is
	 *                                  not one inside the local folder
	 */
	private int downloadDirectoryContents(SFTPClient sftpClient, String remoteDirectory, Path localDirectory)
			throws IOException {
		Files.createDirectories(localDirectory);

		int downloaded = 0;
		for (RemoteResourceInfo remoteInfo : sftpClient.ls(remoteDirectory)) {
			String name = remoteInfo.getName();
			if (".".equals(name) || "..".equals(name)) {
				continue;
			}
			Path target = Utility.resolveWithin(localDirectory, name);
			if (remoteInfo.getAttributes().getType() == Type.DIRECTORY) {
				downloaded += downloadDirectoryContents(sftpClient, remoteInfo.getPath(), target);
			} else {
				sftpClient.get(remoteInfo.getPath(), new FileSystemFile(target.toString()));
				downloaded++;
			}
		}
		return downloaded;
	}

	@Override
	public String copyToStorage(String localFilePath, String storageFolderPath, Map<String, Object> metadata)
			throws Exception {
		SSHClient sshClient = null;
		SFTPClient sftpClient = null;
		try {
			if (this.newConnection) {
				classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
				sshClient = getSSHClient();
				sftpClient = sshClient.newSFTPClient();
				classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
			} else {
				sftpClient = getSharedClient();
			}
			if (localFilePath == null || localFilePath.isEmpty()) {
				throw new NullPointerException("Must define the local location of the file to push");
			}
			if (storageFolderPath == null || storageFolderPath.isEmpty()) {
				throw new NullPointerException("Must define the location of the storage folder to move to");
			}

			storageFolderPath = storageFolderPath.replace("\\", "/");
			localFilePath = localFilePath.replace("\\", "/");

			if (!storageFolderPath.startsWith("/")) {
				storageFolderPath = "/" + storageFolderPath;
			}

			// without its folder on the server, a file
			// would be stored under the name of the folder
			sftpClient.mkdirs(storageFolderPath);

			// a transfer of its own, since the filter is for the folder of this call only.
			// It leaves out a symbolic link that leads out of the folder
			Path localPath = Paths.get(localFilePath);
			SFTPFileTransfer transfer = new SFTPFileTransfer(sftpClient.getSFTPEngine());
			transfer.setUploadFilter(
					file -> !Utility.isLinkOutOfFolder(localPath, ((FileSystemFile) file).getFile().toPath()));
			transfer.upload(new FileSystemFile(localFilePath), storageFolderPath);
		} finally {
			if (this.newConnection) {
				close(sftpClient, sshClient);
			}
		}
		return null;
	}

	@Override
	public void copyToLocal(String storageFilePath, String localFolderPath, String versionId) throws Exception {
		if (versionId != null && !versionId.trim().isEmpty()) {
			throw new UnsupportedOperationException("Object versioning is not supported by SFTP");
		}

		SSHClient sshClient = null;
		SFTPClient sftpClient = null;
		try {
			if (this.newConnection) {
				classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
				sshClient = getSSHClient();
				sftpClient = sshClient.newSFTPClient();
				classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
			} else {
				sftpClient = getSharedClient();
			}
			if (storageFilePath == null || storageFilePath.isEmpty()) {
				throw new NullPointerException("Must define the storage location of the file to download");
			}
			if (localFolderPath == null || localFolderPath.isEmpty()) {
				throw new NullPointerException("Must define the location of the local folder to move to");
			}

			storageFilePath = storageFilePath.replace("\\", "/");
			localFolderPath = localFolderPath.replace("\\", "/");

			if (!storageFilePath.startsWith("/")) {
				storageFilePath = "/" + storageFilePath;
			}

			LocalDestFile ldf = new FileSystemFile(localFolderPath);
			sftpClient.get(storageFilePath, ldf);
		} finally {
			if (this.newConnection) {
				close(sftpClient, sshClient);
			}
		}
	}

	@Override
	public void deleteFromStorage(String storagePath, boolean leaveFolderStructure) throws Exception {
		SSHClient sshClient = null;
		SFTPClient sftpClient = null;
		try {
			if (this.newConnection) {
				classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
				sshClient = getSSHClient();
				sftpClient = sshClient.newSFTPClient();
				classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
			} else {
				sftpClient = getSharedClient();
			}
			if (storagePath == null || storagePath.isEmpty()) {
				throw new NullPointerException("Must define the storage location of the file to delete");
			}
			storagePath = storagePath.replace("\\", "/");

			if (!storagePath.startsWith("/")) {
				storagePath = "/" + storagePath;
			}

			FileAttributes attributes = sftpClient.statExistence(storagePath);
			if (attributes == null) {
				throw new IllegalArgumentException("Storage file/folder " + storagePath + " does not exist");
			}

			if (attributes.getType() == FileMode.Type.DIRECTORY) {
				if (leaveFolderStructure) {
					recursivelyDeleteFiles(sftpClient, storagePath);
				} else {
					sftpClient.rmdirs(storagePath);
				}
			} else {
				sftpClient.rm(storagePath);
			}
		} finally {
			if (this.newConnection) {
				close(sftpClient, sshClient);
			}
		}
	}

	@Override
	public void deleteFolderFromStorage(String storageFolderPath) throws Exception {
		SSHClient sshClient = null;
		SFTPClient sftpClient = null;
		try {
			if (this.newConnection) {
				classLogger.info("Connecting to SFTP server {} on port {}", this.host, this.port);
				sshClient = getSSHClient();
				sftpClient = sshClient.newSFTPClient();
				classLogger.info("Connected to SFTP server {} on port {}", this.host, this.port);
			} else {
				sftpClient = getSharedClient();
			}
			if (storageFolderPath == null || storageFolderPath.isEmpty()) {
				throw new NullPointerException("Must define the storage location of the folder to delete");
			}
			storageFolderPath = storageFolderPath.replace("\\", "/");

			if (!storageFolderPath.startsWith("/")) {
				storageFolderPath = "/" + storageFolderPath;
			}

			FileAttributes attributes = sftpClient.statExistence(storageFolderPath);
			if (attributes == null) {
				throw new IllegalArgumentException("Storage folder " + storageFolderPath + " does not exist");
			}

			if (attributes.getType() != FileMode.Type.DIRECTORY) {
				throw new IllegalArgumentException("Storage path " + storageFolderPath + " is not a directory");
			}

			sftpClient.rmdirs(storageFolderPath);
		} finally {
			if (this.newConnection) {
				close(sftpClient, sshClient);
			}
		}
	}

	/**
	 * Deletes the files of a directory and of every directory below it, and leaves
	 * the directories in place.
	 *
	 * @param sftpClient       the open client
	 * @param storageDirectory the directory to empty, absolute
	 * @throws IOException if a listing or a delete fails
	 */
	private void recursivelyDeleteFiles(SFTPClient sftpClient, String storageDirectory) throws IOException {
		List<RemoteResourceInfo> ls = sftpClient.ls(storageDirectory);
		for (RemoteResourceInfo f : ls) {
			if (f.getAttributes().getType() == FileMode.Type.DIRECTORY) {
				recursivelyDeleteFiles(sftpClient, f.getPath());
			} else {
				sftpClient.rm(f.getPath());
			}
		}
	}

}
