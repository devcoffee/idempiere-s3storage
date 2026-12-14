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

package org.idempiere.s3storage.util;

import java.io.File;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

import org.compiere.model.MStorageProvider;
import org.compiere.util.CLogger;
import org.compiere.util.Util;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;

public class S3Util {

	private static final CLogger log = CLogger.getCLogger(S3Util.class);

	/** Column of AD_StorageProvider with the bucket name */
	public static final String COLUMNNAME_S3Bucket = "S3Bucket";

	/**
	 * S3 clients are thread safe and expensive to create (HTTP client, credential and endpoint
	 * resolution), so one client/presigner is kept per distinct provider configuration.
	 * The key is the configuration itself, so a change in the provider record results in a new client.
	 */
	private static final Map<String, S3Client> s_clients = new ConcurrentHashMap<>();
	private static final Map<String, S3Presigner> s_presigners = new ConcurrentHashMap<>();

	private static boolean isAwsS3(MStorageProvider prov) {
		String url = prov.getURL();
		return url != null && url.contains("amazonaws.com");
	}

	private static String getConfigKey(MStorageProvider prov) {
		return new StringBuilder()
				.append(prov.getURL()).append('|')
				.append(prov.get_ValueAsString("S3EndPoint")).append('|')
				.append(prov.get_ValueAsString("S3Region")).append('|')
				.append(prov.getUserName()).append('|')
				.append(prov.getPassword())
				.toString();
	}

	private static StaticCredentialsProvider getCredentials(MStorageProvider prov) {
		return StaticCredentialsProvider.create(AwsBasicCredentials.create(prov.getUserName(), prov.getPassword()));
	}

	/**
	 * Get the (shared) S3 client for the storage provider. Do not close the returned client.
	 * @param prov
	 * @return S3Client
	 */
	public static S3Client getS3Client(MStorageProvider prov) {
		return s_clients.computeIfAbsent(getConfigKey(prov), k -> buildS3Client(prov));
	}

	/**
	 * @deprecated use {@link #getS3Client(MStorageProvider)}, which reuses the client
	 */
	@Deprecated
	public static S3Client createS3Client(MStorageProvider prov) {
		return getS3Client(prov);
	}

	private static S3Client buildS3Client(MStorageProvider prov) {
		String regionStr = prov.get_ValueAsString("S3Region");
		UrlConnectionHttpClient urlConnection = (UrlConnectionHttpClient) UrlConnectionHttpClient.builder().build();

		if (isAwsS3(prov)) {
			return S3Client.builder()
					.region(Region.of(regionStr))
					.credentialsProvider(getCredentials(prov))
					.httpClient(urlConnection).build();
		} else {
			return S3Client.builder().region(Region.of(regionStr))
					.endpointOverride(getEndpoint(prov.get_ValueAsString("S3EndPoint")))
					.credentialsProvider(getCredentials(prov))
					.forcePathStyle(true)
					.httpClient(urlConnection).build();
		}
	}

	/**
	 * Get the (shared) presigner for the storage provider. Do not close the returned presigner.
	 * @param prov
	 * @return S3Presigner
	 */
	public static S3Presigner getPresigner(MStorageProvider prov) {
		return s_presigners.computeIfAbsent(getConfigKey(prov), k -> buildPresigner(prov));
	}

	private static S3Presigner buildPresigner(MStorageProvider prov) {
		S3Presigner.Builder builder = S3Presigner.builder()
				.region(Region.of(prov.get_ValueAsString("S3Region")))
				.credentialsProvider(getCredentials(prov));
		if (!isAwsS3(prov)) {
			builder.endpointOverride(getEndpoint(prov.get_ValueAsString("S3EndPoint")))
					.serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
		}
		return builder.build();
	}

	/**
	 * Generate a presigned GET URL for an object
	 * @param prov storage provider
	 * @param key object key
	 * @param fileName optional file name to be suggested to the browser (Content-Disposition)
	 * @param expiresInSeconds lifetime of the URL
	 * @return presigned URL or null on error
	 */
	public static String presignGetObject(MStorageProvider prov, String key, String fileName, long expiresInSeconds) {
		if (Util.isEmpty(key) || expiresInSeconds <= 0)
			return null;
		try {
			GetObjectRequest.Builder getRequest = GetObjectRequest.builder()
					.bucket(prov.get_ValueAsString(COLUMNNAME_S3Bucket))
					.key(key);
			if (!Util.isEmpty(fileName)) {
				String encoded = URLEncoder.encode(fileName, StandardCharsets.UTF_8).replace("+", "%20");
				getRequest.responseContentDisposition("attachment; filename*=UTF-8''" + encoded);
			}
			GetObjectPresignRequest presignRequest = GetObjectPresignRequest.builder()
					.signatureDuration(Duration.ofSeconds(expiresInSeconds))
					.getObjectRequest(getRequest.build())
					.build();
			return getPresigner(prov).presignGetObject(presignRequest).url().toExternalForm();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error generating presigned URL for " + key, e);
		}
		return null;
	}

	/**
	 * Check if the object exist on Bucket
	 *
	 * @return Boolean
	 */
	public static boolean exists(S3Client s3Client, String bucket, String key) {
		try {
			HeadObjectRequest headObjectRequest = HeadObjectRequest.builder().bucket(bucket).key(key).build();
			return s3Client.headObject(headObjectRequest).sdkHttpResponse().isSuccessful();
		} catch (NoSuchKeyException e) {
			if (log.isLoggable(Level.FINE)) log.fine("Object not found: " + key);
		}
		return false;
	}

	/**
	 * Get object size in bytes
	 * @return size or -1 if the object does not exist or on error
	 */
	public static long getObjectSize(S3Client s3Client, String bucket, String key) {
		try {
			HeadObjectRequest headObjectRequest = HeadObjectRequest.builder().bucket(bucket).key(key).build();
			Long size = s3Client.headObject(headObjectRequest).contentLength();
			return size != null ? size : -1;
		} catch (NoSuchKeyException e) {
			log.warning("Object not found: " + key);
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error reading size of " + key, e);
		}
		return -1;
	}

	/**
	 * Get object content
	 * @return content or null if the object does not exist or on error
	 */
	public static byte[] getObject(S3Client s3Client, String bucket, String key) {
		try {
			GetObjectRequest getObjectRequest = GetObjectRequest.builder().bucket(bucket).key(key).build();
			return s3Client.getObjectAsBytes(getObjectRequest).asByteArray();
		} catch (NoSuchKeyException e) {
			log.warning("Object not found: " + key);
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error reading " + key, e);
		}
		return null;
	}

	/**
	 * Get object content as stream; the caller must close the stream
	 * @return stream or null if the object does not exist or on error
	 */
	public static InputStream getObjectAsStream(S3Client s3Client, String bucket, String key) {
		try {
			GetObjectRequest getObjectRequest = GetObjectRequest.builder().bucket(bucket).key(key).build();
			return s3Client.getObject(getObjectRequest);
		} catch (NoSuchKeyException e) {
			log.warning("Object not found: " + key);
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error reading " + key, e);
		}
		return null;
	}

	public static boolean putObject(S3Client s3Client, String bucket, String path, File file) {
		return putObject(s3Client, bucket, path, file, null);
	}

	public static boolean putObject(S3Client s3Client, String bucket, String path, File file, String contentType) {
		try {
			PutObjectRequest.Builder objectRequest = PutObjectRequest.builder().bucket(bucket).key(path);
			if (!Util.isEmpty(contentType))
				objectRequest.contentType(contentType);
			s3Client.putObject(objectRequest.build(), RequestBody.fromFile(file));
			return true;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
		}
		return false;
	}

	public static boolean putObjectFomBytes(S3Client s3Client, String bucket, String path, byte[] bytes) {
		return putObjectFomBytes(s3Client, bucket, path, bytes, null);
	}

	public static boolean putObjectFomBytes(S3Client s3Client, String bucket, String path, byte[] bytes, String contentType) {
		try {
			PutObjectRequest.Builder objectRequest = PutObjectRequest.builder().bucket(bucket).key(path);
			if (!Util.isEmpty(contentType))
				objectRequest.contentType(contentType);
			s3Client.putObject(objectRequest.build(), RequestBody.fromBytes(bytes));
			return true;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
		}
		return false;
	}

	public static boolean deleteObject(S3Client s3Client, String bucket, String path) {
		try {
			DeleteObjectRequest objectRequest = DeleteObjectRequest.builder().bucket(bucket).key(path).build();
			s3Client.deleteObject(objectRequest);
			return true;
		} catch (Exception e) {
			log.log(Level.SEVERE, "error", e);
		}
		return false;
	}

	/**
	 * Returns the endpoint from URL provided
	 *
	 * @return URI
	 */
	private static URI getEndpoint(String endpointStr) {
		return URI.create(endpointStr);
	}
}
