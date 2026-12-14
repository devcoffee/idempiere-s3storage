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
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.logging.Level;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.Result;
import javax.xml.transform.Source;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;

import org.adempiere.exceptions.AdempiereException;
import org.compiere.model.IAttachmentLazyDataSource;
import org.compiere.model.IAttachmentStore;
import org.compiere.model.MAttachment;
import org.compiere.model.MAttachmentEntry;
import org.compiere.model.MAttachmentFile;
import org.compiere.model.MStorageProvider;
import org.compiere.model.MSysConfig;
import org.compiere.util.CLogger;
import org.compiere.util.Env;
import org.compiere.util.Util;
import org.idempiere.s3storage.util.S3Util;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.SAXException;

public class AttachmentS3Compatible implements IAttachmentStore {

	private static final CLogger log = CLogger.getCLogger(AttachmentS3Compatible.class);

	@Override
	public boolean loadLOBData(MAttachment attach, MStorageProvider prov) {
		String attachmentPathRoot = getAttachmentPathRoot(prov);
		// Reset
		attach.m_items = new ArrayList<MAttachmentEntry>();
		byte[] data = null;
		if (! MAttachment.LIST_IN_ATTACHMENT_FILE.equals(attach.getTitle())) {
			data = attach.getBinaryData();
			if (data == null || data.length == 0)
				return true;
		}
		return loadEntries(attach, data, attachmentPathRoot, prov);
	}

	/**
	 * Load the entries without downloading the content: each entry gets a lazy data source
	 * that downloads the object from the bucket only when the content is requested.
	 */
	private boolean loadEntries(MAttachment attach, byte[] data, String attachmentPathRoot, MStorageProvider prov) {
		if (MAttachment.LIST_IN_ATTACHMENT_FILE.equals(attach.getTitle())) {
			for (MAttachmentFile attachFile : attach.getAttachmentFiles()) {
				String key = toKey(attach, attachmentPathRoot, attachFile.getFilePath());
				if (Util.isEmpty(key)) {
					log.severe("no file path for " + attachFile);
					attach.m_items.add(new MAttachmentEntry("~" + attachFile.getFileName() + "~", "".getBytes(), attach.m_items.size() + 1));
					continue;
				}
				long size = attachFile.getFileSize() != null ? attachFile.getFileSize().longValue() : -1;
				IAttachmentLazyDataSource ds = new S3AttachmentLazyDataSource(prov, key, size);
				MAttachmentEntry entry = new MAttachmentEntry(attachFile.getFileName(), attach.m_items.size() + 1, ds);
				entry.setSHA256Sum(attachFile.getSHA256Checksum());
				attach.m_items.add(entry);
			}
		} else {
			NodeList entries = getEntriesFromXML(data);
			if (entries == null)
				return true;

			for (int i = 0; i < entries.getLength(); i++) {
				final Node entryNode = entries.item(i);
				final NamedNodeMap attributes = entryNode.getAttributes();
				final Node fileNode = attributes.getNamedItem("file");
				final Node nameNode = attributes.getNamedItem("name");
				if (fileNode == null || nameNode == null) {
					log.severe("no filename for entry " + i);
					attach.m_items = null;
					return false;
				}
				String key = toKey(attach, attachmentPathRoot, fileNode.getNodeValue());
				IAttachmentLazyDataSource ds = new S3AttachmentLazyDataSource(prov, key, -1);
				attach.m_items.add(new MAttachmentEntry(nameNode.getNodeValue(), attach.m_items.size() + 1, ds));
			}
		}
		return true;
	}

	@Override
	public boolean save(MAttachment attach, MStorageProvider prov) {
		return save(attach, prov, true);
	}

	@Override
	public boolean save(MAttachment attach, MStorageProvider prov, boolean beforeSave) {
		String attachmentPathRoot = getAttachmentPathRoot(prov);

		if (attach.m_items == null || attach.m_items.size() == 0) {
			attach.setBinaryData(null);
			return true;
		}

		boolean listInAttachmentFile = MSysConfig.getBooleanValue(MSysConfig.ATTACHMENT_SAVE_LIST_IN_AD_ATTACHMENTFILE, true, Env.getAD_Client_ID(Env.getCtx()));
		if (beforeSave) {
			if (listInAttachmentFile) {
				attach.setBinaryData(null);
				attach.setTitle(MAttachment.LIST_IN_ATTACHMENT_FILE);
				return true;
			}
			return saveAsXML(attach, prov, attachmentPathRoot);
		} else if (listInAttachmentFile) {
			for (int i = 0; i < attach.m_items.size(); i++) {
				MAttachmentEntry entry = attach.m_items.get(i);
				String itemName = entry.getName();
				if (itemName.startsWith("~") && itemName.endsWith("~")) {
					// file not found in the bucket, keep the existing AD_AttachmentFile record as is
					continue;
				}
				String key = storeEntry(attach, prov, attachmentPathRoot, entry, itemName);
				if (key == null) {
					log.warning("Attachment file not found: " + itemName);
					continue;
				}
				String filePathToStore = toPathToStore(attach, attachmentPathRoot, key);
				if (log.isLoggable(Level.FINE)) log.fine(filePathToStore);
				MAttachmentFile af = MAttachmentFile.get(attach, itemName);
				af.setFilePath(filePathToStore);
				af.setFileSize(BigDecimal.valueOf(entry.getSize()));
				af.setSeqNo(i+1);
				af.setSHA256Checksum(entry.getSHA256Sum());
				af.setMIMEType(entry.getContentType());
				af.saveEx(attach.get_TrxName());
			}
			for (MAttachmentFile oldAF : attach.getAttachmentFiles()) {
				boolean found = false;
				for (MAttachmentEntry entry : attach.m_items) {
					String entryName = entry.getName();
					if (entryName != null && entryName.startsWith("~") && entryName.endsWith("~"))
						entryName = entryName.substring(1, entryName.length() - 1);
					if (oldAF.getFileName() != null && oldAF.getFileName().equals(entryName)) {
						found = true;
						break;
					}
				}
				if (!found) {
					if (log.isLoggable(Level.FINE)) log.fine("delete old attachment file " + oldAF);
					oldAF.deleteEx(true, attach.get_TrxName());
				}
			}
			attach.setBinaryData(null);
			attach.setTitle(MAttachment.LIST_IN_ATTACHMENT_FILE);
		}
		return true;
	}

	/**
	 * Save the list of entries as XML in AD_Attachment.BinaryData (ATTACHMENT_SAVE_LIST_IN_AD_ATTACHMENTFILE=N)
	 */
	private boolean saveAsXML(MAttachment attach, MStorageProvider prov, String attachmentPathRoot) {
		// list of old entries, to preserve the location of files not found
		NodeList xmlEntries = null;
		byte[] oldData = (byte[]) attach.get_ValueOld(MAttachment.COLUMNNAME_BinaryData);
		Object oldTitleObj = attach.get_ValueOld(MAttachment.COLUMNNAME_Title);
		if (oldData != null && oldData.length > 0 && oldTitleObj != null && MAttachment.XML.equals(oldTitleObj.toString()))
			xmlEntries = getEntriesFromXML(oldData);

		try {
			final DocumentBuilder builder = DocumentBuilderFactory.newInstance().newDocumentBuilder();
			final Document document = builder.newDocument();
			final Element root = document.createElement("attachments");
			document.appendChild(root);
			document.setXmlStandalone(true);
			for (int i = 0; i < attach.m_items.size(); i++) {
				MAttachmentEntry item = attach.m_items.get(i);
				if (log.isLoggable(Level.FINE)) log.fine(item.toString());
				String itemName = item.getName();
				if (itemName.startsWith("~") && itemName.endsWith("~")) {
					itemName = itemName.substring(1, itemName.length()-1);
					if (xmlEntries != null) {
						for (int x = 0; x < xmlEntries.getLength(); x++) {
							final NamedNodeMap attributes = xmlEntries.item(x).getAttributes();
							final Node fileNode = attributes.getNamedItem("file");
							final Node nameNode = attributes.getNamedItem("name");
							if (fileNode != null && nameNode != null && itemName.equals(nameNode.getNodeValue())) {
								// file was not found but we preserve the old location just in case is temporary
								final Element entry = document.createElement("entry");
								entry.setAttribute("name", itemName);
								entry.setAttribute("file", fileNode.getNodeValue());
								root.appendChild(entry);
								break;
							}
						}
					}
					continue;
				}
				String key = storeEntry(attach, prov, attachmentPathRoot, item, itemName);
				if (key == null)
					throw new AdempiereException("Attachment file not found: " + itemName);
				final Element entry = document.createElement("entry");
				entry.setAttribute("name", attach.getEntryName(i));
				entry.setAttribute("file", toPathToStore(attach, attachmentPathRoot, key));
				root.appendChild(entry);
			}

			final Source source = new DOMSource(document);
			final ByteArrayOutputStream bos = new ByteArrayOutputStream();
			final Result result = new StreamResult(bos);
			final Transformer xformer = TransformerFactory.newInstance().newTransformer();
			xformer.transform(source, result);
			if (log.isLoggable(Level.FINE)) log.fine(bos.toString());
			attach.setBinaryData(bos.toByteArray());
			attach.setTitle(MAttachment.XML);
			return true;
		} catch (AdempiereException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "saveLOBData", e);
		}
		attach.setBinaryData(null);
		return false;
	}

	/**
	 * Make sure the entry content is stored in the bucket of the provider.<br/>
	 * An entry already stored in this provider and not changed is not uploaded again.
	 * @return object key of the entry, or null if the entry has no content
	 */
	private String storeEntry(MAttachment attach, MStorageProvider prov, String attachmentPathRoot, MAttachmentEntry entry, String itemName) {
		S3AttachmentLazyDataSource s3ds = getS3DataSource(entry, prov);
		if (s3ds != null && !entry.isUpdated()) {
			if (log.isLoggable(Level.FINE)) log.fine("unchanged, not uploaded: " + s3ds.getKey());
			return s3ds.getKey();
		}

		String bucketStr = prov.get_ValueAsString(S3Util.COLUMNNAME_S3Bucket);
		String key = attachmentPathRoot + getAttachmentPathSnippet(attach) + itemName;
		boolean ok;
		long size;
		if (entry.isUpdated()) {
			// updated through MAttachment.updateEntry: getFile() could still return the previous content
			byte[] data = entry.getData();
			if (data == null)
				return null;
			size = data.length;
			ok = S3Util.putObjectFomBytes(S3Util.getS3Client(prov), bucketStr, key, data, entry.getContentType());
		} else {
			File entryFile = entry.getFile();
			if (entryFile == null)
				return null;
			size = entryFile.length();
			if (log.isLoggable(Level.FINE)) log.fine("move file to S3 compatible Storage: " + entryFile.getAbsolutePath() + " -> " + key);
			ok = S3Util.putObject(S3Util.getS3Client(prov), bucketStr, key, entryFile, entry.getContentType());
		}
		if (!ok)
			throw new AdempiereException("Error saving S3 object: " + itemName);

		// from now on the entry points to the stored object, so a new save does not upload it again
		entry.setLazyDataSource(new S3AttachmentLazyDataSource(prov, key, size));
		entry.setUpdated(false);
		return key;
	}

	@Override
	public boolean delete(MAttachment attach, MStorageProvider prov) {
		if (attach.m_items == null)
			return true;
		String bucketStr = prov.get_ValueAsString(S3Util.COLUMNNAME_S3Bucket);
		String attachmentPathRoot = getAttachmentPathRoot(prov);
		// best effort, like the file system provider: a failure leaves an orphan object but must not block the delete
		for (MAttachmentEntry entry : attach.m_items) {
			String key = getEntryKey(attach, prov, attachmentPathRoot, entry);
			if (!S3Util.deleteObject(S3Util.getS3Client(prov), bucketStr, key))
				log.warning("unable to delete S3 object " + key);
		}
		attach.m_items.clear();
		return true;
	}

	@Override
	public boolean deleteEntry(MAttachment attach, MStorageProvider prov, int index) {
		String bucketStr = prov.get_ValueAsString(S3Util.COLUMNNAME_S3Bucket);
		final MAttachmentEntry entry = attach.m_items.get(index);
		String key = getEntryKey(attach, prov, getAttachmentPathRoot(prov), entry);
		if (!S3Util.deleteObject(S3Util.getS3Client(prov), bucketStr, key)) {
			log.severe("Error deleting S3 object: " + key);
			return false;
		}
		attach.m_items.remove(index);
		if (attach.get_ID() > 0) // the attachment has not been deleted
			attach.saveEx(); // must save here as the operation cannot be rolled back on the bucket
		if (log.isLoggable(Level.CONFIG)) log.config("Index=" + index + " - NewSize=" + attach.m_items.size());
		return true;
	}

	/**
	 * Presigned URL for direct download of the entry from the bucket (IDEMPIERE-7054)
	 */
	@Override
	public String getPresignedURL(MAttachment attachment, MStorageProvider prov, int entryIndex, long expiresInSeconds) {
		MAttachmentEntry entry = attachment.getEntry(entryIndex);
		if (entry == null)
			return null;
		String name = entry.getName();
		if (name.startsWith("~") && name.endsWith("~"))
			return null; // file not found in the bucket
		String key = getEntryKey(attachment, prov, getAttachmentPathRoot(prov), entry);
		return S3Util.presignGetObject(prov, key, name, expiresInSeconds);
	}

	/**
	 * @return the S3 data source of the entry if it points to an object of this provider, otherwise null
	 */
	private S3AttachmentLazyDataSource getS3DataSource(MAttachmentEntry entry, MStorageProvider prov) {
		IAttachmentLazyDataSource ds = entry.getLazyDataSource();
		if (ds instanceof S3AttachmentLazyDataSource && ((S3AttachmentLazyDataSource) ds).isFrom(prov))
			return (S3AttachmentLazyDataSource) ds;
		return null;
	}

	/**
	 * Object key of the entry: the key it was loaded from, or the default location of the record
	 */
	private String getEntryKey(MAttachment attach, MStorageProvider prov, String attachmentPathRoot, MAttachmentEntry entry) {
		S3AttachmentLazyDataSource s3ds = getS3DataSource(entry, prov);
		if (s3ds != null)
			return s3ds.getKey();
		String name = entry.getName();
		if (name.startsWith("~") && name.endsWith("~"))
			name = name.substring(1, name.length() - 1);
		return attachmentPathRoot + getAttachmentPathSnippet(attach) + name;
	}

	/** Stored path (with placeholder) to object key */
	private String toKey(MAttachment attach, String attachmentPathRoot, String filePath) {
		if (Util.isEmpty(filePath))
			return null;
		return filePath.replace(attach.ATTACHMENT_FOLDER_PLACEHOLDER, attachmentPathRoot);
	}

	/** Object key to stored path (with placeholder) */
	private String toPathToStore(MAttachment attach, String attachmentPathRoot, String key) {
		if (key.startsWith(attachmentPathRoot))
			return attach.ATTACHMENT_FOLDER_PLACEHOLDER + key.substring(attachmentPathRoot.length());
		return key;
	}

	/**
	 * Get the entries from the XML
	 *
	 * @param data
	 * @return
	 */
	private NodeList getEntriesFromXML(byte[] data) {
		NodeList entries = null;
		try {
			DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
			factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
			final DocumentBuilder builder = factory.newDocumentBuilder();
			final Document document = builder.parse(new ByteArrayInputStream(data));
			entries = document.getElementsByTagName("entry");
		} catch (SAXException sxe) {
			Exception x = sxe;
			if (sxe.getException() != null)
				x = sxe.getException();
			log.log(Level.SEVERE, x.getMessage(), x);
		} catch (ParserConfigurationException | IOException e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		}
		return entries;
	}

	/**
	 * Returns a path snippet, containing client, org, table and record id
	 * (record UUID for records without numeric id, as the file system provider does).
	 *
	 * @return String
	 */
	private String getAttachmentPathSnippet(MAttachment attach) {
		StringBuilder pathSnippet = new StringBuilder().append(attach.getAD_Client_ID()).append("/")
				.append(attach.getAD_Org_ID()).append("/").append(attach.getAD_Table_ID()).append("/");
		if (attach.getRecord_ID() > 0)
			pathSnippet.append(attach.getRecord_ID());
		else
			pathSnippet.append(attach.getRecord_UU());
		pathSnippet.append("/");
		return pathSnippet.toString();
	}

	/**
	 * Returns the path root
	 *
	 * @return String
	 */
	private String getAttachmentPathRoot(MStorageProvider prov) {
		String attachmentPathRoot = prov.getFolder();
		if (attachmentPathRoot == null)
			attachmentPathRoot = "";
		if (attachmentPathRoot.startsWith("/"))
			attachmentPathRoot = attachmentPathRoot.replaceFirst("/", "");
		// keep "/" for an empty folder: existing objects were stored with this root
		if (!attachmentPathRoot.endsWith("/"))
			attachmentPathRoot = attachmentPathRoot + "/";
		return attachmentPathRoot;
	}

}
