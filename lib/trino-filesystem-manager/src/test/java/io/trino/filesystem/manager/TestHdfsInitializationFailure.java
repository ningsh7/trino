/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.filesystem.manager;

import com.google.inject.CreationException;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.util.Collection;
import java.util.List;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestHdfsInitializationFailure
{
    @Test
    void testFailureSurvivesClassLoaderClose()
            throws Exception
    {
        RuntimeException result;
        try (HdfsClassLoader loader = newClassLoader()) {
            Throwable failure = newCreationException(loader);
            failure.addSuppressed(new IllegalStateException("cleanup failure"));
            result = HdfsFileSystemLoader.initializationFailure("create", new InvocationTargetException(failure));
        }

        assertThat(result)
                .hasMessageContaining("Failed to create HDFS:")
                .hasMessageContaining("Unable to create injector")
                .hasMessageContaining("Invalid Kerberos credentials")
                .hasMessageContaining("Suppressed: java.lang.IllegalStateException: cleanup failure")
                .hasMessageContaining("Caused by: java.lang.IllegalArgumentException: keytab cannot be read")
                .hasNoCause();
        assertThat(getStackTraceAsString(result)).contains("Invalid Kerberos credentials");
        assertThat(getStackTraceAsString(result)).doesNotContain("NoClassDefFoundError");
    }

    @Test
    void testUnrenderedGuiceFailureCannotBeReadAfterClose()
            throws Exception
    {
        Throwable failure;
        try (HdfsClassLoader loader = newClassLoader()) {
            failure = newCreationException(loader);
        }

        assertThatThrownBy(failure::getMessage).isInstanceOf(NoClassDefFoundError.class);
    }

    private static HdfsClassLoader newClassLoader()
    {
        return new HdfsClassLoader(List.of(CreationException.class.getProtectionDomain().getCodeSource().getLocation()));
    }

    private static Throwable newCreationException(ClassLoader loader)
            throws ReflectiveOperationException
    {
        Object message = loader.loadClass("com.google.inject.spi.Message")
                .getConstructor(String.class, Throwable.class)
                .newInstance("Invalid Kerberos credentials", new IllegalArgumentException("keytab cannot be read"));
        return (Throwable) loader.loadClass(CreationException.class.getName())
                .getConstructor(Collection.class)
                .newInstance(List.of(message));
    }
}
