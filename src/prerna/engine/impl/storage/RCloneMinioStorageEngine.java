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

import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.util.Utility;

public class RCloneMinioStorageEngine extends AbstractRCloneStorageEngine {

	{
		this.PROVIDER = "s3";
		this.TRANSFER_LIMIT = "4";
	}

	/**
	 * Yes, this is the minio engine But the keys are the same as S3 with exception
	 * of requiring endpoint
	 */
	public static final String MINIO_REGION_KEY = "MINIO_REGION";
	public static final String MINIO_ACCESS_KEY = "MINIO_ACCESS_KEY";
	public static final String MINIO_SECRET_KEY = "MINIO_SECRET_KEY";
	public static final String MINIO_ENDPOINT_KEY = "MINIO_ENDPOINT";

	// this is not really needed
	public static final String MINIO_BUCKET_KEY = "MINIO_BUCKET";

	// specific values - while not final they shouldn't be modified
	private transient String REGION = null;
	private transient String ACCESS_KEY = null;
	private transient String SECRET_KEY = null;
	private transient String ENDPOINT = null;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		this.REGION = smssProp.getProperty(MINIO_REGION_KEY);
		this.ACCESS_KEY = smssProp.getProperty(MINIO_ACCESS_KEY);
		this.SECRET_KEY = smssProp.getProperty(MINIO_SECRET_KEY);
		this.ENDPOINT = smssProp.getProperty(MINIO_ENDPOINT_KEY);

		// this is technically not required for minio
		this.BUCKET = smssProp.getProperty(MINIO_BUCKET_KEY);
	}

	@Override
	public String createRCloneConfig() throws IOException, InterruptedException {
		String rcloneConfig = Utility.getRandomString(10);

		runRcloneProcess(rcloneConfig, RCLONE, "config", "create", rcloneConfig, PROVIDER, "access_key_id", ACCESS_KEY,
				"secret_access_key", SECRET_KEY, "region", REGION, "endpoint", ENDPOINT);

		return rcloneConfig;
	}

	@Override
	public StorageTypeEnum getStorageType() {
		return StorageTypeEnum.RCLONE_MINIO;
	}

}
