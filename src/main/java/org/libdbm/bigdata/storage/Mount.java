package org.libdbm.bigdata.storage;

/**
 * A storage and the root within it that an engine may reach.
 *
 * @param storage the storage
 * @param root    the location within it that reads and writes must stay under
 */
public record Mount(Storage storage, Location root) {
}
