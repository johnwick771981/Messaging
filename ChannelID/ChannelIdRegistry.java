
package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.Timestamp;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;

import java.nio.ByteBuffer;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * ChannelIdRegistry contains the namespace to ChannelId mapping and
 * also persists this information to the disk. Currently, it just reads
 * the table of ChannelIds from a file on startup and has support to
 * write out ChannelId to the same file whenever we assign a new one.
 */
public class ChannelIdRegistry
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(ChannelIdRegistry.class);

    /**
     * The version number used in the header of registry file. This need to
     * be changed whenever the format of the registry file changes.
     */
    private static final byte VERSION = 100;

    /**
     * Length of the header we write into the registry file. Currently, this
     * includes one byte for version and 8 bytes for registry creation time.
     */
    private static final int HEADER_LENGTH = 9;

    /**
     * Used to write the table to the disk.
     */
    private BufferedOutputStream myOutputStream;

    /**
     * A mapping read from the disk.
     */
    private final Map<String, ChannelId> myNamespaceToIdMap =
        new ConcurrentHashMap<>();

    /**
     * The next free integer available for assignment as a ChannelId.
     */
    private int myFreeId;

    /**
     * The top-level ChannelId recovered from the existing ChannelIdRegistry
     * file, if any. This will also be null for Central Resolver's registry
     * file since it doesn't have any top-level ChannelId.
     */
    private ChannelId myRecoveredTopLevelChannelId;

    /**
     * Registry file creation timestamp in milliseconds since the epoch.
     */
    private long myRegistryCreationTimeMs;

    /**
     * {@link #myRegistryCreationTimeMs} in human readable format.
     */
    private String myRegistryCreationTimestamp;

    /**
     * Exception thrown to indicate that the registry is malformed
     * or corrupted.
     */
    private static class MalformedRegistryException extends Exception
    {
        private static final long serialVersionUID = 1L;

        /**
         * Constructor.
         *
         * @param msg The exception message.
         */
        public MalformedRegistryException(String msg)
        {
            super(msg);
        }
    }

    /**
     * Constructor.
     *
     * @param registryFile The filename that holds the resolver's
     *                     namespace to ChannelId map records.
     * @param requiresWriteAccess Flag to indicate that write access is needed
     *                            on registry file. This is generally needed only
     *                            for SWIFT resolvers. Debugging tools don't need
     *                            write access on the registry so this will be
     *                            false for them.
     */
    public ChannelIdRegistry(String registryFile, boolean requiresWriteAccess)
    {
        // ChannelIds start at 1 because 0 is reserved for the '/' channel.
        myFreeId = 1;
        myRegistryCreationTimeMs = System.currentTimeMillis();
        myRecoveredTopLevelChannelId = null;

        // Initialize the registry.
        init(registryFile, requiresWriteAccess);
    }

    /**
     * Initialize the registry from the given file and open output streams
     * if we need write access to the file.
     *
     * @param registryFile The filename that holds the resolver's
     *                     namespace to ChannelId map records.
     * @param requiresWriteAccess Flag to indicate that write access is needed
     *                            on registry file.
     */
    private void init(String registryFile, boolean requiresWriteAccess)
    {
        // This should be true if we successfully read header from the
        // registry file.
        boolean hasHeader = false;
        LOG.info("Trying to read ChannelIdRegistry file " + registryFile);

        try (BufferedInputStream inputStream = new BufferedInputStream(
            new FileInputStream(registryFile)))
        {
            try {
                hasHeader = readHeader(inputStream);
            }
            catch (MalformedRegistryException e) {
                // When the registry file is malformed, we ignore if we have
                // opened the registry in read-only mode and ignore the
                // malformed header.
                if (requiresWriteAccess) {
                    throw new RuntimeException(e);
                }
            }

            // If we could read a header, try reading the ChannelIds.
            if (hasHeader) {
                try {
                    while (readNextRecord(inputStream)) {
                        // If the ChannelId record has been read successfully,
                        // increment freeId, which represents the number of
                        // existing namespaces.
                        myFreeId++;
                    }
                }
                catch (MalformedRegistryException ex) {
                    // When the registry file is malformed, we ignore if we
                    // are only reading the registry but recover all the valid
                    // records. However, we throw RuntimeException if we have
                    // write access to the registry since we should not write
                    // new records to the corrupted registry file.
                    if (requiresWriteAccess) {
                        throw new RuntimeException(ex);
                    }
                }
            }

            LOG.info(
                "Done reading ChannelId registry file " + registryFile
                + (myRecoveredTopLevelChannelId == null ? "" : ", recovered "
                    + "top-level ChannelId is " + myRecoveredTopLevelChannelId));
        }
        catch (FileNotFoundException e) {
            // ChannelIdRegistry file does not exist, so we have to
            // create one now.
            LOG.info("Creating the ChannelId registry file: " + registryFile);
        }
        catch (IOException e) {
            throw new RuntimeException(
                "Failed to initialize ChannelIdRegistry from " +
                "backup file " + registryFile, e);
        }

        // Initialize the output stream only if the file is writable.
        if (requiresWriteAccess) {
            try {
                // Open the registry file in append mode.
                myOutputStream = new BufferedOutputStream(
                    new FileOutputStream(registryFile, true));

                // If there is no header for the registry file, we should
                // write one now.
                if (!hasHeader) {
                    writeHeader(myOutputStream);
                }
            }
            catch (IOException e) {
                throw new RuntimeException(
                    "Failed to create output stream for "
                    + "ChannelIDRegistry file: " + registryFile, e);
            }
        }
    }

    /**
     * Returns the ChannelId assigned to the given namespace.
     */
    public ChannelId get(String namespace)
    {
        return myNamespaceToIdMap.get(namespace);
    }

    /**
     * Returns the top-level channelId recovered from the existing
     * ChannelIdRegistry file.
     *
     * <p>It returns null if no top-level ChannelId is recovered
     * (for cases like no existing ChannelIdRegistry file) or if
     * this is Central Resolver's ChannelIdRegistry.
     */
    public ChannelId getRecoveredTopLevelChannelId()
    {
        return myRecoveredTopLevelChannelId;
    }

    /**
     * Returns the map from namespace to the corresponding ChannelId.
     */
    public Map<String, ChannelId> getNamespaceToIdMap()
    {
        return myNamespaceToIdMap;
    }

    /**
     * Returns the next free integer that can be used in ChannelId.
     */
    public int getFreeId()
    {
        return myFreeId;
    }

    /**
     * Returns the registry creation time in milliseconds since the epoch.
     */
    public long getRegistryCreationTimeMs()
    {
        return myRegistryCreationTimeMs;
    }

    /**
     * Returns the registry creation time in human readable timestamp format.
     */
    public String getReadableRegistryCreationTime()
    {
        if (myRegistryCreationTimestamp == null) {
            myRegistryCreationTimestamp =
                Timestamp.getInstance(myRegistryCreationTimeMs).toString();
        }

        return myRegistryCreationTimestamp;
    }

    /**
     * Closes the output stream used to write to the registry file.
     */
    public void close()
    {
        if (myOutputStream != null) {
            try {
                myOutputStream.close();
            }
            catch (IOException e) {
                throw new RuntimeException(
                    "Failed to close the output stream.", e);
            }
        }
    }

    /**
     * Serializes a single (ChannelId, namespace) mapping to the disk and
     * also adds it to the map.
     *
     * @param channelId The ChannelId mapped to the given namespace.
     * @param namespace The namespace.
     */
    public void put(ChannelId channelId, String namespace)
    {
        writeIdRecord(myOutputStream, channelId, namespace);

        // Put the entry in our namespace to ChannelId map so that
        // the map is up-to-date with all the entries.
        myNamespaceToIdMap.put(namespace, channelId);
        myFreeId++;
    }

    /**
     * Dumps the current namespace to ChannelId mappings to the given file
     * including header at the top of the file.
     *
     * @param fileName The file name into which the registry has to be dumped.
     */
    public void dumpToFile(String fileName)
    {
        try (BufferedOutputStream outputStream = new BufferedOutputStream(
                new FileOutputStream(fileName, true)))
        {

            // Write the header in the beginning of the file.
            writeHeader(outputStream);

            // Write all the namespace to ChannelId mappings.
            for (Map.Entry<String, ChannelId> entry :
                myNamespaceToIdMap.entrySet())
            {
                writeIdRecord(outputStream, entry.getValue(), entry.getKey());
            }
        }
        catch (FileNotFoundException e) {
            throw new RuntimeException(
                "Could not create the file: " + fileName, e);
        }
        catch (IOException e) {
            throw new RuntimeException(
                "Could not dump the registry to file: " + fileName, e);
        }
    }

    /**
     * Writes a header (version, registry creation time) to the registry file.
     */
    private void writeHeader(BufferedOutputStream outputStream)
    {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_LENGTH);
        buf.put(VERSION);
        buf.putLong(myRegistryCreationTimeMs);
        buf.rewind();

        try {
            outputStream.write(buf.array(),
                               buf.arrayOffset() + buf.position(),
                               HEADER_LENGTH);
            outputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException(
                "Failed to write header to the registry file.", e);
        }
    }

    /**
     * Reads the registry header from the ChannelIdRegistry file.
     *
     * @param inputStream The input stream using which we can read the
     *                    ChannelIdRegistry file.
     * @return True if the header was read completely. False, otherwise.
     * @throws MalformedRegistryException if the registry is corrupted.
     */
    private boolean readHeader(BufferedInputStream inputStream)
        throws MalformedRegistryException
    {
        try {
            ByteBuffer buf = ByteBuffer.allocate(HEADER_LENGTH);

            // Read the header.
            int bytesRead =
                inputStream.read(buf.array(),
                                 buf.arrayOffset() + buf.position(),
                                 HEADER_LENGTH);

            // The file could be empty in which case we cannot read any bytes.
            if (bytesRead == -1) {
                return false;
            }
            else if (bytesRead < HEADER_LENGTH) {
                throw new MalformedRegistryException(
                    "Found ChannelIdRegistry with corrupted header.");
            }

            byte version = buf.get();
            if (version != VERSION) {
                throw new RuntimeException(
                    "Version mismatch for the ChannelIdRegistry file. "
                    + "Expected: " + VERSION + "; Read: " + version);
            }

            myRegistryCreationTimeMs = buf.getLong();
            return true;
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to read registry time.", e);
        }
    }

    /**
     * Serializes a single (ChannelId, namespace) mapping to the disk.
     *
     * @param channelId The ChannelId mapped to the given namespace.
     * @param namespace The namespace.
     */
    private static void writeIdRecord(BufferedOutputStream outputStream,
                                      ChannelId channelId,
                                      String namespace)
    {
        try {
            // Record has the following format.
            ByteBuffer buf = ByteBuffer.allocate(
                4 +                                // size of the record
                channelId.getSerializedLength() +  // channelId
                SwiftMessage.serializedStringLength(namespace)
            );

            // Give some space for the size of the record.
            buf.position(4);

            channelId.write(buf);

            SwiftMessage.stringToBuffer(namespace, buf);

            // Write the record size.
            buf.flip();
            buf.putInt(buf.remaining() - 4);
            buf.rewind();

            outputStream.write(buf.array(),
                               buf.arrayOffset() + buf.position(),
                               buf.remaining());

            outputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to write out ID record", e);
        }
    }

    /**
     * Reads a single namespace to ChannelId mapping from the registry file
     * and updates in the {@link #myNamespaceToIdMap}
     *
     * @param inputStream The input stream to read the data from.
     * @return True if a record was successfully read. False if we have
     *         reached the end of the stream.
     * @throws MalformedRegistryException if the registry is corrupted.
     */
    private boolean readNextRecord(BufferedInputStream inputStream)
        throws MalformedRegistryException
    {
        try {
            ByteBuffer buf = ByteBuffer.allocate(4);

            // read in the record size
            int bytesRead = inputStream.read(
                buf.array(),
                buf.arrayOffset() + buf.position(),
                4);

            // There might not be any more records.
            if (bytesRead == -1) {
                return false;
            }
            else if (bytesRead < 4) {
                throw new MalformedRegistryException(
                    "ChannelId registry is corrupted.");
            }

            int recordSize = buf.getInt();

            // now get the rest of the record
            buf = ByteBuffer.allocate(recordSize);

            bytesRead = inputStream.read(
                buf.array(),
                buf.arrayOffset() + buf.position(),
                buf.remaining());

            if (bytesRead < buf.remaining()) {
                throw new MalformedRegistryException(
                    "ChannelId registry is corrupted.");
            }

            ChannelId id = ChannelId.read(buf);
            String namespace = SwiftMessage.bufferToString(buf);
            myNamespaceToIdMap.put(namespace, id);

            // Get the top level channel Id for this namespace if the
            // number of elements in channel id is greater than 1.
            if (id.numElements() > 1) {
                ChannelId topLevelId = ChannelId.get(id.elementAt(0));

                // We also handle case where the top-level id may contain
                // multiple elements. Note that this doesn't currently exist
                // in practice in our SWIFT deployment.
                for (int i = 1; i < id.numElements() - 1; i++) {
                    topLevelId.append(id.elementAt(i));
                }

                if (myRecoveredTopLevelChannelId == null) {
                    myRecoveredTopLevelChannelId = topLevelId;
                }

                // We expect all the ids to have same top level id.
                if (!myRecoveredTopLevelChannelId.equals(topLevelId)) {
                    throw new RuntimeException("Detected multiple top-level "
                        + "ChannelIds in this resolver's existing "
                        + "ChannelIdRegistry file. Aborting...");
                }
            }

            // We have read a record successfully.
            return true;
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to read ChannelId record", e);
        }
    }
}
