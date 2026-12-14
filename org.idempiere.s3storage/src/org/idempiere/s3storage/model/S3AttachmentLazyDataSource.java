/******************************************************************************
 * Product: iDempiere ERP & CRM Smart Business Solution                       *
 * Copyright (C) 2012 devCoffee Soluções em Tecnologia                        *
 * This program is free software; you can redistribute it and/or modify it    *
 * under the terms version 2 of the GNU General Public License as published   *
 * by the Free Software Foundation. This program is distributed in the hope   *
 * that it will be useful, but WITHOUT ANY WARRANTY; without even the implied *
 * warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.           *
 * See the GNU General Public License for more details.                       *
 * You should have received a copy of the GNU General Public License along    *
 * with this program; if not, write to the Free Software Foundation, Inc.,    *
 * 59 Temple Place, Suite 330, Boston, MA 02111-1307 USA.                     *
 *****************************************************************************/

package org.idempiere.s3storage.model;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;

import org.compiere.model.IAttachmentLazyDataSource;
import org.compiere.model.MStorageProvider;
import org.idempiere.s3storage.util.S3Util;

/**
 * Attachment entry content stored in a S3 compatible bucket.<br/>
 * Only the object key is kept; the content is downloaded on first use,
 * so opening an attachment does not transfer every file from the bucket.
 */
public class S3AttachmentLazyDataSource implements IAttachmentLazyDataSource {

	private final MStorageProvider provider;
	private final String bucket;
	private final String key;
	/** size in bytes, -1 when unknown */
	private long size;

	/**
	 * @param provider storage provider holding the object
	 * @param key object key
	 * @param size size in bytes if known (from AD_AttachmentFile), -1 if unknown
	 */
	public S3AttachmentLazyDataSource(MStorageProvider provider, String key, long size) {
		this.provider = provider;
		this.bucket = provider.get_ValueAsString(S3Util.COLUMNNAME_S3Bucket);
		this.key = key;
		this.size = size;
	}

	@Override
	public byte[] getData() {
		byte[] data = S3Util.getObject(S3Util.getS3Client(provider), bucket, key);
		if (data != null)
			size = data.length;
		return data != null ? data : new byte[0];
	}

	@Override
	public InputStream getInputStream() {
		InputStream is = S3Util.getObjectAsStream(S3Util.getS3Client(provider), bucket, key);
		return is != null ? is : new ByteArrayInputStream(new byte[0]);
	}

	@Override
	public long getSize() {
		if (size < 0) {
			long s = S3Util.getObjectSize(S3Util.getS3Client(provider), bucket, key);
			size = s >= 0 ? s : 0;
		}
		return size;
	}

	/**
	 * Content is remote, there is no local file; MAttachmentEntry creates a temporary file when needed
	 */
	@Override
	public File getFile() {
		return null;
	}

	/**
	 * @return object key in the bucket
	 */
	public String getKey() {
		return key;
	}

	/**
	 * @return true if the object belongs to the given storage provider (same record and bucket)
	 */
	public boolean isFrom(MStorageProvider prov) {
		return prov != null
				&& prov.getAD_StorageProvider_ID() == provider.getAD_StorageProvider_ID()
				&& bucket != null && bucket.equals(prov.get_ValueAsString(S3Util.COLUMNNAME_S3Bucket));
	}
}
