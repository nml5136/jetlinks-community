package org.jetlinks.community.collector.spi;

/**
 * One trusted driver per provider ID, registered as a Spring bean or Java SPI.
 * Validation and creation of the lazy transport must not perform network I/O.
 */
public interface CollectorProvider<C extends ChannelConfig> {
    DriverDescriptor descriptor();

    Class<C> configType();

    void validate(C config);

    CollectorConnection open(C config);
}
